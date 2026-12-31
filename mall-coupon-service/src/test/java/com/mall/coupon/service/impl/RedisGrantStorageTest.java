package com.mall.coupon.service.impl;

import com.mall.common.util.IdGenerator;
import com.mall.common.util.LuaScriptExecutor;
import com.mall.coupon.domain.entity.CouponTemplate;
import com.mall.coupon.domain.enums.CouponEnums;
import com.mall.coupon.domain.vo.CouponClaimReceipt;
import com.mall.coupon.service.impl.CouponIssueLedger.Request;
import com.mall.coupon.service.impl.RedisCouponGrants.Grant;
import com.zaxxer.hikari.HikariDataSource;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class RedisGrantStorageTest {
    private static final String SCRIPT = "redis/coupon-redis-wallet.lua";
    private static final String INDEX = "coupon:redis-wallet:recovery";
    private static final String HASH = "coupon:redis-wallet:{45}";
    private static final List<String> KEYS = List.of(HASH, HASH + ":pending", INDEX);

    private static CouponTemplate template(LocalDateTime now) {
        var template = new CouponTemplate();
        template.setId(45L);
        template.setName("sample");
        template.setType(CouponEnums.TYPE_FIXED);
        template.setDiscountValue(BigDecimal.ONE);
        template.setThreshold(BigDecimal.TEN);
        template.setMerchantId(123L);
        template.setTotal(2);
        template.setPerUserLimit(1);
        template.setStartTime(now.minusDays(1));
        template.setEndTime(now.plusDays(2));
        template.setValidDays(1);
        template.setStatus(CouponEnums.TEMPLATE_DRAFT);
        return template;
    }

    @Test
    void publicationAndDispatchShareThePinnedIdentity() {
        var lua = mock(LuaScriptExecutor.class);
        var ids = mock(IdGenerator.class);
        var grants = new RedisCouponGrants(lua, ids);
        var template = template(LocalDateTime.now().withNano(0));
        assertThrows(IllegalStateException.class, () -> grants.seed(template));
        grants.pinSeedEpoch("version");
        var zone = ZoneId.systemDefault();
        var start = Long.toString(template.getStartTime().atZone(zone).toEpochSecond());
        var end = Long.toString(template.getEndTime().atZone(zone).toEpochSecond());
        when(lua.executeStrings(SCRIPT, KEYS, "seed", "", "45", "2", "1", start, end, "version"))
                .thenReturn(List.of("UNKNOWN")).thenReturn(List.of("version"));
        assertThrows(IllegalStateException.class, () -> grants.seed(template));
        template.setRedisIssueEpoch(grants.seed(template));
        when(lua.executeStrings(SCRIPT, KEYS, "open", "version", "45")).thenReturn(List.of("OK"));
        when(lua.executeStrings(SCRIPT, KEYS, "published", "version", "45")).thenReturn(List.of("OK"));
        grants.open(template);
        assertTrue(grants.published(template));
        var request = new Request(12, "A", "origin");
        when(ids.nextId()).thenReturn(151L);
        when(lua.executeStrings(SCRIPT, KEYS, "draft", "version", "45", "12", "A", "151"))
                .thenReturn(List.of("NOT_STARTED"));
        assertEquals(List.of("NOT_STARTED"), grants.allocate(template, List.of(request)));
        template.setStatus(CouponEnums.TEMPLATE_ACTIVE);
        when(lua.executeStrings(SCRIPT, KEYS, "allocate", "version", "45", "12", "A", "151", "12", "A", "151"))
                .thenReturn(List.of("UNKNOWN")).thenReturn(List.of("151:1001"));
        var requests = List.of(request, request);
        assertEquals(List.of("UNKNOWN", "UNKNOWN"), grants.allocate(template, requests));
        assertThrows(DataIntegrityViolationException.class, () -> grants.allocate(template, requests));
        when(lua.executeStrings(SCRIPT, KEYS, "close", "version", "45")).thenReturn(List.of("UNKNOWN")).thenReturn(List.of("OK"));
        assertThrows(IllegalStateException.class, () -> grants.close(template));
        grants.close(template);
        template.setStatus(CouponEnums.TEMPLATE_ENDED);
        when(lua.executeStrings(SCRIPT, KEYS, "replay", "version", "45", "12", "A", "151"))
                .thenReturn(List.of("151:1001"));
        assertEquals(List.of("151:1001"), grants.allocate(template, List.of(request)));
    }

    @Test
    void recoveryUsesExactBuyerKeyAndVoucherNumberOutsideTransactions() {
        var lua = mock(LuaScriptExecutor.class);
        var grants = new RedisCouponGrants(lua, mock());
        var template = template(LocalDateTime.now());
        template.setRedisIssueEpoch("v");
        when(lua.executeStrings(SCRIPT, List.of(INDEX, INDEX, INDEX), "due")).thenReturn(List.of("45"));
        assertEquals(List.of(45L), grants.dueTemplates());
        when(lua.executeStrings(SCRIPT, KEYS, "scan", "v", "45")).thenReturn(List.of("UNKNOWN"))
                .thenReturn(List.of("invalid", "61:1000")).thenReturn(List.of("12:key", "61:1000"));
        assertThrows(IllegalStateException.class, () -> grants.pending(template));
        assertThrows(DataIntegrityViolationException.class, () -> grants.pending(template));
        var original = grants.grant(12, "key", "61:1000");
        assertEquals(List.of(original), grants.pending(template));
        when(lua.executeStrings(SCRIPT, KEYS, "lookup", "v", "45", "12:key"))
                .thenReturn(List.of("EXPIRED:61:1000")).thenReturn(List.of());
        assertEquals(original, grants.grant(12, "key", grants.lookup(template, 12, "key")));
        assertThrows(DataIntegrityViolationException.class, () -> grants.lookup(template, 12, "key"));
        when(lua.executeStrings(SCRIPT, KEYS, "expire", "v", "45", "12:key", "61")).thenReturn(List.of("OK"));
        when(lua.executeStrings(SCRIPT, KEYS, "ack", "v", "45", "12:key")).thenReturn(List.of("OK"));
        grants.expire(template, original);
        grants.acknowledge(template, List.of(original));
        assertFalse(TransactionSynchronizationManager.isActualTransactionActive());
        TransactionSynchronizationManager.setActualTransactionActive(true);
        try {
            assertThrows(IllegalStateException.class, grants::dueTemplates);
        } finally {
            TransactionSynchronizationManager.setActualTransactionActive(false);
        }
    }

    @Test
    void committedRowsKeepTheirIdentityAndLateGrantsCannotCommit() throws SQLException {
        var database = new DriverManagerDataSource(
                "jdbc:h2:mem:" + UUID.randomUUID() + ";MODE=MySQL;DATABASE_TO_UPPER=false", "sa", "");
        var source = mock(HikariDataSource.class);
        when(source.getJdbcUrl()).thenReturn("jdbc:mysql://127.0.0.1:3306/mall_coupon");
        when(source.getConnection()).thenAnswer(call -> database.getConnection());
        var jdbc = new JdbcTemplate(source);
        try (Connection keeper = database.getConnection()) {
            assertFalse(keeper.isClosed());
            jdbc.execute("CREATE TABLE user_coupon(id BIGINT PRIMARY KEY,user_id BIGINT NOT NULL,template_id BIGINT NOT NULL,"
                    + "merchant_id BIGINT,request_key VARCHAR(64) NOT NULL,coupon_name VARCHAR(128),type INT,discount_value DECIMAL(12,2),"
                    + "max_discount_amount DECIMAL(12,2),threshold DECIMAL(12,2),target INT,product_code VARCHAR(64),status INT,"
                    + "expire_time TIMESTAMP,create_time TIMESTAMP,update_time TIMESTAMP,UNIQUE(template_id,user_id,request_key))");
            var rows = new RedisCouponWalletRows(source, new CouponIssueTransactions(new DataSourceTransactionManager(source)));
            var now = LocalDateTime.now().withNano(0);
            var template = template(now);
            var first = new Grant(2, "first", 301, now);
            var second = new Grant(3, "second", 302, now);
            var late = new Grant(4, "late", 303, now.minusDays(3));
            assertNull(rows.lookup(template, 2, "first"));
            assertEquals(CouponClaimReceipt.of(301, false), rows.confirmExpiry(template, first));
            assertEquals(CouponClaimReceipt.expiredUndelivered(303), rows.confirmExpiry(template, late));
            assertThrows(RedisCouponWalletRows.DeadlineReached.class, () -> rows.persist(template, List.of(first, late)));
            assertEquals(0, jdbc.queryForObject("SELECT COUNT(*) FROM user_coupon", Integer.class));
            rows.persist(template, List.of(second, first));
            var saved = rows.lookup(template, List.of(first.identity(), second.identity()));
            assertEquals(2, saved.size());
            assertEquals(CouponClaimReceipt.of(301, true), saved.get(first.identity()).receipt(template, first));
            assertThrows(DataIntegrityViolationException.class, () -> saved.get(first.identity()).receipt(template, second));
            assertEquals(CouponClaimReceipt.of(301, true), rows.confirmExpiry(template, first));
            var other = new Grant(4, "other", 304, now);
            assertThrows(DataIntegrityViolationException.class, () -> rows.persist(template, List.of(other, second)));
            var checked = rows.inspect(template, List.of(first, second, other, late));
            assertEquals(CouponClaimReceipt.of(301, true), checked.receipt(template, first));
            assertEquals(CouponClaimReceipt.of(302, true), checked.receipt(template, second));
            assertEquals(CouponClaimReceipt.of(304, false), checked.receipt(template, other));
            assertEquals(CouponClaimReceipt.expiredUndelivered(303), checked.receipt(template, late));
            var wrongBuyer = new Grant(9, "first", 301, now);
            var wrongNumber = new Grant(2, "first", 305, now);
            assertThrows(DataIntegrityViolationException.class, () -> checked.receipt(template, wrongBuyer));
            assertThrows(DataIntegrityViolationException.class, () -> checked.receipt(template, wrongNumber));
            jdbc.update("UPDATE user_coupon SET status=1 WHERE id=301");
            assertEquals(CouponClaimReceipt.of(301, true), rows.lookup(template, 2, "first"));
            assertNull(rows.lookup(template, 3, "first"));
            template.setMerchantId(555L);
            assertThrows(DataIntegrityViolationException.class, () -> rows.lookup(template, 2, "first"));
        }
    }
}
