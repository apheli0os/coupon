package com.mall.coupon.service.impl;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.mall.common.message.CouponClaimMessage;
import com.mall.common.util.IdGenerator;
import com.mall.common.util.LuaScriptExecutor;
import com.mall.coupon.cache.UserCouponCacheService;
import com.mall.coupon.consumer.CouponClaimConsumer;
import com.mall.coupon.mapper.CouponIssueMapper;
import com.mall.coupon.mapper.CouponStockOperationMapper;
import com.mall.coupon.mapper.CouponTemplateBucketMapper;
import com.mall.coupon.mapper.CouponTemplateMapper;
import com.mall.coupon.mapper.UserCouponMapper;
import com.mall.coupon.service.CouponClaimReservations;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.ibatis.mapping.Environment;
import org.apache.ibatis.session.Configuration;
import org.apache.ibatis.session.SqlSessionFactoryBuilder;
import org.apache.shardingsphere.driver.api.yaml.YamlShardingSphereDataSourceFactory;
import org.apache.shardingsphere.driver.jdbc.core.datasource.ShardingSphereDataSource;
import org.mybatis.spring.SqlSessionTemplate;
import org.mybatis.spring.transaction.SpringManagedTransactionFactory;
import org.springframework.aop.framework.ProxyFactory;
import org.springframework.core.io.ClassPathResource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.annotation.AnnotationTransactionAttributeSource;
import org.springframework.transaction.interceptor.TransactionInterceptor;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

final class IssueShardFixture implements AutoCloseable {
    final List<HikariDataSource> pools;
    final List<JdbcTemplate> physical;
    final ShardingSphereDataSource logical;
    final CouponClaimConsumer consumer;
    final CouponIssueLedger ledger;
    final CouponTemplateMapper templates;
    final CouponIssueTransactions tx;
    final CouponIssueMapper issues;
    final CouponStockOperationMapper operations;
    final CouponTemplateBucketMapper bucketMapper;
    final CouponIssueDelivery delivery;
    final CouponIssueShardExecutor executor = new CouponIssueShardExecutor(2);
    final CouponIssueSnapshot snapshots;
    final CouponIssueHolds holds = mock(CouponIssueHolds.class);
    final UserCouponCacheService cache = mock(UserCouponCacheService.class);
    final CouponIssueMetrics metrics;
    final Map<Long, CouponClaimMessage> authorized = new ConcurrentHashMap<>();
    final Set<Long> completed = ConcurrentHashMap.newKeySet();
    final SimpleMeterRegistry counters = new SimpleMeterRegistry();

    IssueShardFixture(boolean mysql) throws Exception {
        this(mysql ? Integer.parseInt(System.getenv("COUPON_ISSUE_MYSQL_PORT")) : 0,
                mysql ? System.getenv("COUPON_ISSUE_MYSQL_ID") : null,
                mysql ? "coupon_probe" : null, mysql ? System.getenv("COUPON_ISSUE_MYSQL_PASSWORD") : null);
    }

    IssueShardFixture(int port, String serverId, String username, String password) throws Exception {
        boolean mysql = username != null;
        if (mysql && (port < 1024 || port > 65535 || serverId == null || serverId.isBlank() || password == null)) {
            throw new IllegalArgumentException("Expected a disposable MySQL instance");
        }
        String unique = UUID.randomUUID().toString().replace("-", "");
        pools = List.of(pool(port, username, password, unique, 0), pool(port, username, password, unique, 1));
        physical = pools.stream().map(JdbcTemplate::new).toList();
        if (!mysql) {
            createH2();
        } else {
            for (var db : physical) {
                assertEquals(serverId, db.queryForObject("SELECT @@server_uuid", String.class));
                assertEquals(0L, db.queryForObject("SELECT COUNT(*) FROM user_coupon_0", Long.class));
            }
            assertEquals(0L, physical.get(0).queryForObject("SELECT COUNT(*) FROM coupon_template", Long.class));
        }
        String yaml = new ClassPathResource("sharding.yaml").getContentAsString(StandardCharsets.UTF_8);
        logical = (ShardingSphereDataSource) YamlShardingSphereDataSourceFactory.createDataSource(
                Map.of("ds0", pools.get(0), "ds1", pools.get(1)),
                yaml.substring(yaml.indexOf("rules:")).getBytes(StandardCharsets.UTF_8));
        var config = new Configuration(new Environment("coupon-issuance", new SpringManagedTransactionFactory(), logical));
        config.setMapUnderscoreToCamelCase(true);
        config.addMapper(CouponTemplateMapper.class);
        config.addMapper(UserCouponMapper.class);
        config.addMapper(CouponIssueMapper.class);
        config.addMapper(CouponStockOperationMapper.class);
        config.addMapper(CouponTemplateBucketMapper.class);
        var session = new SqlSessionTemplate(new SqlSessionFactoryBuilder().build(config));
        templates = session.getMapper(CouponTemplateMapper.class);
        var coupons = session.getMapper(UserCouponMapper.class);
        issues = session.getMapper(CouponIssueMapper.class);
        operations = session.getMapper(CouponStockOperationMapper.class);
        bucketMapper = session.getMapper(CouponTemplateBucketMapper.class);
        var manager = new DataSourceTransactionManager(logical);
        tx = new CouponIssueTransactions(manager);
        var wallet = new CouponIssueWallet(coupons, tx, logical);
        var claims = reservations();
        var id = new AtomicLong(1_820_000_000_000_000_000L);
        var generator = mock(IdGenerator.class);
        when(generator.nextId()).thenAnswer(call -> id.incrementAndGet());
        snapshots = new CouponIssueSnapshot(new ObjectMapper().findAndRegisterModules());
        metrics = new CouponIssueMetrics(counters);
        ledger = new CouponIssueLedger(templates, issues, wallet, holds, snapshots, tx, generator, metrics, claims);
        var store = new CouponIssueBatchStore(logical, counters);
        var writer = new CouponWalletBatchWriter(logical, counters);
        assertFalse(store.enabled());
        assertFalse(writer.enabled());
        ledger.attachBatchStore(store);
        wallet.configureWriter(writer);
        delivery = new CouponIssueDelivery(ledger, wallet, snapshots, holds, claims, cache,
                mock(), issues, metrics, executor);
        delivery.configureSnapshotReuse(true, counters);
        var handler = new CouponClaimConsumer(coupons, mock(LuaScriptExecutor.class), claims, delivery);
        var advice = new TransactionInterceptor();
        advice.setTransactionManager(manager);
        advice.setTransactionAttributeSource(new AnnotationTransactionAttributeSource());
        advice.afterPropertiesSet();
        var proxy = new ProxyFactory(handler);
        proxy.setProxyTargetClass(true);
        proxy.addAdvice(advice);
        consumer = (CouponClaimConsumer) proxy.getProxy();
    }

    private HikariDataSource pool(int port, String username, String password, String unique, int index) {
        var cfg = new HikariConfig();
        cfg.setDriverClassName(IssueCommitDriver.class.getName());
        if (username != null) {
            cfg.setJdbcUrl("jdbc:mysql://127.0.0.1:" + port + "/coupon_probe_ds" + index
                    + "?serverTimezone=Asia/Shanghai&preserveInstants=false&allowPublicKeyRetrieval=true"
                    + "&useSSL=false&connectTimeout=3000&socketTimeout=8000");
            cfg.setUsername(username);
            cfg.setPassword(password);
        } else {
            cfg.setJdbcUrl("jdbc:h2:mem:coupon_issue_" + unique + "_" + index + ";MODE=MySQL;DATABASE_TO_UPPER=false;LOCK_TIMEOUT=5000");
            cfg.setUsername("sa");
        }
        cfg.setMinimumIdle(2);
        cfg.setMaximumPoolSize(6);
        cfg.setConnectionTimeout(6000);
        return new HikariDataSource(cfg);
    }

    private void createH2() {
        var issuer = physical.get(0);
        issuer.execute("CREATE ALIAS IF NOT EXISTS MALL_SYSDATE FOR \""
                + IssueCommitDriver.class.getName() + ".h2Sysdate\"");
        issuer.execute("CREATE TABLE coupon_template (id BIGINT PRIMARY KEY, merchant_id BIGINT, total INT, received INT, "
                + "per_user_limit INT, name VARCHAR(128), type INT, discount_value DECIMAL(12,2), threshold DECIMAL(12,2), "
                + "target INT, product_code VARCHAR(64), start_time TIMESTAMP, end_time TIMESTAMP, valid_days INT, "
                + "status INT, create_time TIMESTAMP, update_time TIMESTAMP)");
        issuer.execute("CREATE TABLE coupon_claim_issue (claim_id BIGINT PRIMARY KEY, template_id BIGINT, user_id BIGINT, "
                + "merchant_id BIGINT, request_key VARCHAR(64),user_ordinal BIGINT, payload VARCHAR(8192),trace_id VARCHAR(64),"
                + "accepted_at TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3), retry_at TIMESTAMP, attempts INT DEFAULT 0, "
                + "last_failure VARCHAR(48), delivered_at TIMESTAMP, UNIQUE(template_id,user_id,request_key),"
                + "UNIQUE(template_id,user_id,user_ordinal))");
        issuer.execute("CREATE TABLE coupon_stock_operation (operation_id VARCHAR(36) PRIMARY KEY,template_id BIGINT,"
                + "request_key VARCHAR(64),operator_id BIGINT,operator_role VARCHAR(16),merchant_id BIGINT,"
                + "delta INT,before_total INT,after_total INT,state VARCHAR(8) DEFAULT 'PENDING',"
                + "retry_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,"
                + "applied_at TIMESTAMP, UNIQUE(template_id,request_key), UNIQUE(template_id,after_total))");
        issuer.execute("CREATE TABLE coupon_template_bucket (template_id BIGINT NOT NULL, bucket_id INT NOT NULL,"
                + "quota INT NOT NULL, issued INT NOT NULL DEFAULT 0, confirmed INT NOT NULL DEFAULT 0,"
                + "PRIMARY KEY (template_id, bucket_id),"
                + "CHECK (bucket_id >= 0 AND quota >= 0 AND issued >= 0 AND confirmed >= 0"
                + " AND issued <= quota AND confirmed <= issued))");
        issuer.execute("CREATE TABLE coupon_template_audit_log (id BIGINT)");
        issuer.execute("CREATE TABLE coupon_merchant_account (user_id BIGINT)");
        for (var db : physical) {
            for (int table = 0; table < 4; table++) {
                db.execute("CREATE TABLE user_coupon_" + table + " (id BIGINT PRIMARY KEY, user_id BIGINT, "
                        + "template_id BIGINT, merchant_id BIGINT, coupon_name VARCHAR(128), type INT, "
                        + "discount_value DECIMAL(12,2), max_discount_amount DECIMAL(12,2), threshold DECIMAL(12,2), "
                        + "target INT, product_code VARCHAR(64),status INT,expire_time TIMESTAMP,create_time TIMESTAMP,update_time TIMESTAMP)");
                db.execute("CREATE TABLE coupon_settlement_" + table + " (user_id BIGINT)");
            }
        }
    }

    private CouponClaimReservations reservations() {
        return new CouponClaimReservations(null, null, null) {
            @Override
            public boolean claim(CouponClaimMessage message) {
                return !completed.contains(message.getId());
            }

            @Override
            public List<CouponClaimMessage> claimBatch(List<CouponClaimMessage> messages) {
                return messages.stream().filter(this::claim).toList();
            }

            @Override
            public Map<Long, CouponClaimMessage> snapshots(long template, List<Long> ids) {
                return ids.stream().filter(authorized::containsKey).collect(Collectors.toMap(v -> v, authorized::get));
            }

            @Override
            public void complete(CouponClaimMessage message) {
                completed.add(message.getId());
            }

            @Override
            public void completeBatch(List<CouponClaimMessage> messages) {
                messages.forEach(this::complete);
            }
        };
    }

    void createTemplate(long id, int total) {
        physical.get(0).update("INSERT INTO coupon_template (id,merchant_id,total,received,per_user_limit,name,type,"
                + "discount_value,threshold,target,start_time,end_time,valid_days,status,create_time,update_time)"
                + " VALUES (?,77,?,0,2,'fixture',1,5,0,0,?,?,5,1,NOW(),NOW())",
                id, total, LocalDateTime.now().minusDays(1), LocalDateTime.now().plusDays(2));
    }

    CouponClaimMessage message(long template, long user, long id) {
        var message = new CouponClaimMessage();
        message.setReservationTracked(true);
        message.setId(id);
        message.setUserId(user);
        message.setTemplateId(template);
        message.setMerchantId(77L);
        message.setCouponName("fixture");
        message.setType(1);
        message.setDiscountValue(new BigDecimal("5.00"));
        message.setThreshold(BigDecimal.ZERO);
        message.setTarget(0);
        message.setStatus(0);
        message.setCreateTime(LocalDateTime.now().withNano(0));
        message.setUpdateTime(message.getCreateTime());
        message.setExpireTime(message.getCreateTime().plusDays(1));
        authorized.putIfAbsent(id, message);
        return message;
    }

    void fail(int ds, int nth, boolean committed) {
        IssueCommitDriver.disconnect(pools.get(ds).getJdbcUrl(), nth, committed);
    }

    void assertConsumedFault() {
        pools.forEach(pool -> assertFalse(IssueCommitDriver.armed(pool.getJdbcUrl())));
    }

    int received(long template) {
        return physical.get(0).queryForObject("SELECT received FROM coupon_template WHERE id=?", Integer.class, template);
    }

    long copies(long template) {
        long count = 0;
        for (var db : physical) {
            for (int table = 0; table < 4; table++) {
                count += db.queryForObject("SELECT COUNT(*) FROM user_coupon_" + table + " WHERE template_id=?", Long.class, template);
            }
        }
        return count;
    }

    void assertDelivered(CouponClaimMessage message) {
        long user = message.getUserId();
        assertEquals(1L, physical.get((int) (user / 4 % 2)).queryForObject("SELECT COUNT(*) FROM user_coupon_" + user % 4
                + " WHERE id=? AND user_id=? AND template_id=? AND merchant_id=77 AND discount_value=5",
                Long.class, message.getId(), user, message.getTemplateId()));
        assertEquals(1L, physical.get(0).queryForObject("SELECT COUNT(*) FROM coupon_claim_issue "
                + "WHERE claim_id=? AND user_id=? AND template_id=? AND merchant_id=77 AND delivered_at IS NOT NULL AND retry_at IS NULL",
                Long.class, message.getId(), user, message.getTemplateId()));
    }

    @Override
    public void close() throws Exception {
        executor.close();
        pools.forEach(pool -> IssueCommitDriver.clear(pool.getJdbcUrl()));
        logical.close();
        pools.forEach(HikariDataSource::close);
        counters.close();
    }
}
