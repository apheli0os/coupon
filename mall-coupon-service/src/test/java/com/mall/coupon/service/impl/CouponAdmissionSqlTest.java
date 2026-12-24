package com.mall.coupon.service.impl;

import com.baomidou.mybatisplus.core.MybatisConfiguration;
import com.baomidou.mybatisplus.core.MybatisSqlSessionFactoryBuilder;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.mall.common.ResultCode;
import com.mall.common.exception.BizException;
import com.mall.common.util.IdGenerator;
import com.mall.coupon.domain.enums.CouponEnums;
import com.mall.coupon.domain.model.CouponIssue;
import com.mall.coupon.mapper.CouponIssueMapper;
import com.mall.coupon.mapper.CouponTemplateMapper;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.ibatis.executor.statement.StatementHandler;
import org.apache.ibatis.mapping.Environment;
import org.apache.ibatis.plugin.Interceptor;
import org.apache.ibatis.plugin.Intercepts;
import org.apache.ibatis.plugin.Invocation;
import org.apache.ibatis.plugin.Signature;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mybatis.spring.SqlSessionTemplate;
import org.mybatis.spring.transaction.SpringManagedTransactionFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.mock.env.MockEnvironment;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.sql.Connection;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongFunction;
import java.util.stream.LongStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class CouponAdmissionSqlTest {
    @Intercepts(@Signature(type = StatementHandler.class, method = "prepare", args = {Connection.class, Integer.class}))
    private static final class Statements implements Interceptor {
        private int transactional;
        private int outside;
        private int locks;

        @Override
        public Object intercept(Invocation invocation) throws Throwable {
            if (TransactionSynchronizationManager.isActualTransactionActive()) {
                transactional++;
                if (((StatementHandler) invocation.getTarget()).getBoundSql().getSql().endsWith("FOR UPDATE")) {
                    locks++;
                }
            } else {
                outside++;
            }
            return invocation.proceed();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void comparesFullAdmissionTransactionsAndRollsBackAnUnknownReservation(boolean combined) throws Exception {
        var db = new DriverManagerDataSource("jdbc:h2:mem:" + UUID.randomUUID() + ";MODE=MySQL", "sa", "");
        var registry = new SimpleMeterRegistry();
        try (var keeper = db.getConnection(); var ddl = keeper.createStatement()) {
            ddl.execute("CREATE TABLE coupon_template(id BIGINT PRIMARY KEY, total INT, received INT, status INT,"
                    + "per_user_limit INT, valid_days INT, start_time TIMESTAMP, end_time TIMESTAMP)");
            ddl.execute("CREATE TABLE coupon_claim_issue(claim_id BIGINT PRIMARY KEY, template_id BIGINT, user_id BIGINT,"
                    + "merchant_id BIGINT, request_key VARCHAR(64), user_ordinal BIGINT, payload VARCHAR(4096),"
                    + "trace_id VARCHAR(64), attempts INT DEFAULT 0, delivered_at TIMESTAMP, retry_at TIMESTAMP,"
                    + "UNIQUE(template_id,user_id,request_key), UNIQUE(template_id,user_id,user_ordinal))");
            var sql = new JdbcTemplate(db);
            sql.update("INSERT INTO coupon_template VALUES(17,80,0,?,2,1,DATEADD('DAY',-1,NOW()),DATEADD('DAY',1,NOW()))",
                    CouponEnums.TEMPLATE_ACTIVE);
            var statements = new Statements();
            var config = new MybatisConfiguration(new Environment("admission", new SpringManagedTransactionFactory(), db));
            config.setMapUnderscoreToCamelCase(true);
            config.addMapper(CouponTemplateMapper.class);
            config.addMapper(CouponIssueMapper.class);
            config.addInterceptor(statements);
            var session = new SqlSessionTemplate(new MybatisSqlSessionFactoryBuilder().build(config));
            var wallet = mock(CouponIssueWallet.class);
            var holds = mock(CouponIssueHolds.class);
            var ids = mock(IdGenerator.class);
            var sequence = new AtomicLong(100);
            when(ids.nextId()).thenAnswer(call -> sequence.incrementAndGet());
            doReturn((LongFunction<Integer>) buyer -> 1).when(wallet).databases();
            var ledger = new CouponIssueLedger(session.getMapper(CouponTemplateMapper.class),
                    session.getMapper(CouponIssueMapper.class), wallet, holds,
                    new CouponIssueSnapshot(new ObjectMapper().findAndRegisterModules()),
                    new CouponIssueTransactions(new DataSourceTransactionManager(db)), ids, new CouponIssueMetrics(registry), mock());
            ledger.configureBatchQuota(new MockEnvironment().withProperty("mall.coupon.issue.batch-quota-read",
                    Boolean.toString(combined)), registry);
            var requests = requests("first");
            var initial = ledger.acceptBatch(17, requests);
            assertEquals(32, initial.size());
            assertTrue(initial.stream().allMatch(row -> row.result().created() && row.result().issue().userOrdinal() == 1));
            assertEquals(combined ? 3 : 5, statements.transactional);
            assertEquals(1, statements.outside);
            var replay = ledger.acceptBatch(17, requests);
            assertEquals(initial.stream().map(row -> row.result().issue().claimId()).toList(),
                    replay.stream().map(row -> row.result().issue().claimId()).toList());
            assertTrue(replay.stream().noneMatch(row -> row.result().created()));
            assertEquals(combined ? 3 : 5, statements.transactional);
            assertEquals(2, statements.outside);
            statements.transactional = 0;
            doThrow(new IllegalStateException("reservation outcome unknown")).when(holds).reserveBatch(anyList(), eq(2), eq(48L));
            assertThrows(IllegalStateException.class, () -> ledger.acceptBatch(17, requests("second")));
            assertEquals(combined ? 4 : 5, statements.transactional);
            assertEquals(32, sql.queryForObject("SELECT COUNT(*) FROM coupon_claim_issue", Integer.class));
            assertEquals(0, sql.queryForObject("SELECT COUNT(*) FROM coupon_claim_issue WHERE user_ordinal=2", Integer.class));

            statements.transactional = 0;
            statements.outside = 0;
            statements.locks = 0;
            var refused = new BizException(ResultCode.COUPON_LIMIT_EXCEEDED);
            doAnswer(call -> {
                List<CouponIssue> rows = call.getArgument(0);
                throw new CouponIssueHolds.BatchRefusal(rows.get(15), refused);
            }).doNothing().when(holds).reserveBatch(anyList(), eq(2), eq(48L));
            var retried = ledger.acceptBatch(17, requests("second"));
            assertEquals(refused, retried.get(15).failure());
            assertEquals(31, retried.stream().filter(row -> row.acceptance() != null && row.acceptance().created()).count());
            assertEquals(31, sql.queryForObject("SELECT COUNT(*) FROM coupon_claim_issue WHERE user_ordinal=2", Integer.class));
            assertEquals(0, sql.queryForObject("SELECT COUNT(*) FROM coupon_claim_issue WHERE user_id=16 AND user_ordinal=2", Integer.class));
            assertEquals(2, statements.locks);
            assertEquals(combined ? 8 : 10, statements.transactional);
            assertEquals(1, statements.outside);
        } finally {
            registry.close();
        }
    }

    private static List<CouponIssueLedger.Request> requests(String key) {
        return LongStream.rangeClosed(1, 32).mapToObj(buyer -> new CouponIssueLedger.Request(buyer, key, "trace" + buyer)).toList();
    }
}
