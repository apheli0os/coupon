package com.mall.coupon.service.impl;

import com.mall.coupon.domain.model.CouponIssue;
import com.mall.coupon.mapper.CouponIssueMapper.BatchQuota;
import com.mall.coupon.mapper.CouponIssueMapper.RequestKey;
import com.zaxxer.hikari.HikariDataSource;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class CouponIssueBatchStoreTest {
    private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
    private final HikariDataSource source = mock();
    private final Connection connection = mock();
    private final PreparedStatement statement = mock();
    private final CouponIssueBatchStore store = new CouponIssueBatchStore(source, registry);
    private final CouponIssueTransactions transactions = new CouponIssueTransactions(new DataSourceTransactionManager(source));
    private final CouponIssue row = new CouponIssue(61, 17, 51, null, "same-key", 1, "{}", "demo", 0, false);

    @AfterEach
    void close() {
        registry.close();
    }

    @Test
    void freshSummaryKeepsBothBuyerSetsBoundAndDiscardsPartialResultsForReplay() throws Exception {
        mysql();
        var buyers = List.of(17L, 32L);
        assertThrows(IllegalStateException.class, () -> store.freshWallet(11L, List.of()));
        assertThrows(IllegalStateException.class, () -> transactions.commit(() -> store.freshWallet(11L, buyers)));
        ResultSet rows = mock();
        when(statement.executeQuery()).thenReturn(rows);
        when(rows.next()).thenReturn(true, false, true, true, false);
        when(rows.getObject("user_id", Long.class)).thenReturn(32L, 32L, null);
        when(rows.getObject("owned", Long.class)).thenReturn(2L, 2L, 0L);
        assertEquals(Map.of(32L, 2L), store.freshWallet(11L, buyers).orElseThrow());
        verify(statement).setLong(1, 11L);
        verify(statement).setLong(2, 17L);
        verify(statement).setLong(3, 32L);
        verify(statement).setLong(4, 11L);
        verify(statement).setLong(5, 17L);
        verify(statement).setLong(6, 32L);
        assertTrue(store.freshWallet(11L, buyers).isEmpty());
    }

    @Test
    void refusesUnknownDuplicateOrMalformedPreflightRows() throws Exception {
        mysql();
        ResultSet rows = mock();
        when(statement.executeQuery()).thenReturn(rows);
        when(rows.next()).thenReturn(true);
        when(rows.getObject("user_id", Long.class)).thenReturn(7L, 9L, 9L, 9L, null, null, null);
        when(rows.getObject("owned", Long.class)).thenReturn(1L, 2L, 1L, 0L, 1L, 0L, 0L);
        for (int i = 0; i < 5; i++) {
            assertThrows(org.springframework.dao.DataIntegrityViolationException.class, () -> store.freshWallet(11L, List.of(9L)));
        }
    }

    private void mysql() throws Exception {
        when(source.getJdbcUrl()).thenReturn("jdbc:mysql://localhost/coupons");
        when(source.getConnection()).thenReturn(connection);
        when(connection.getAutoCommit()).thenReturn(true);
        when(connection.prepareStatement(anyString())).thenReturn(statement);
        when(statement.getConnection()).thenReturn(connection);
    }

    @Test
    void fusedViewBindsBothBuyerSetsInOneReadOnTheEnlistedConnection() throws Exception {
        mysql();
        var buyers = List.of(17L, 19L);
        assertThrows(IllegalStateException.class, () -> store.fusedBucketView(41L, buyers));
        ResultSet rows = mock();
        when(statement.executeQuery()).thenReturn(rows);
        when(rows.next()).thenReturn(true, false);
        when(rows.getObject(1, Long.class)).thenReturn(41L);
        when(rows.getInt("wallet_history")).thenReturn(1);
        var view = transactions.commit(() -> store.fusedBucketView(41L, buyers));
        assertFalse(view.history());
        assertTrue(view.walletHistory());
        assertEquals(41L, view.template().getId());
        var sql = ArgumentCaptor.forClass(String.class);
        verify(connection).prepareStatement(sql.capture());
        verify(statement).executeQuery();
        assertTrue(sql.getValue().contains("EXISTS (SELECT 1 FROM coupon_claim_issue WHERE template_id=? AND user_id IN (?,?))"));
        assertTrue(sql.getValue().contains("EXISTS (SELECT 1 FROM user_coupon WHERE template_id=? AND user_id IN (?,?))"));
        assertTrue(sql.getValue().endsWith(" FROM coupon_template t WHERE t.id=?"));
        verify(statement).setLong(1, 41L);
        verify(statement).setLong(2, 17L);
        verify(statement).setLong(3, 19L);
        verify(statement).setLong(4, 41L);
        verify(statement).setLong(5, 17L);
        verify(statement).setLong(6, 19L);
        verify(statement).setLong(7, 41L);
        assertEquals(1, registry.get("mall.coupon.issue.fused.bucket.reads").counter().count());
        assertEquals(0, registry.get("mall.coupon.issue.ledger.bucket.fresh").counter().count());
    }

    @Test
    void fusedViewChecksBothMarkersEvenWhenIssuanceHistoryIsAlreadyKnown() throws Exception {
        mysql();
        ResultSet rows = mock();
        when(statement.executeQuery()).thenReturn(rows);
        when(rows.next()).thenReturn(true);
        when(rows.getInt("buyer_history")).thenReturn(1);
        when(rows.getInt("wallet_history")).thenReturn(0, -1, 2);
        when(rows.wasNull()).thenReturn(false, true, false);
        for (int i = 0; i < 3; i++) {
            assertThrows(org.springframework.dao.DataIntegrityViolationException.class,
                    () -> transactions.commit(() -> store.fusedBucketView(41L, List.of(17L))));
        }
        assertEquals(0, registry.get("mall.coupon.issue.fused.bucket.reads").counter().count());
        assertEquals(0, registry.get("mall.coupon.issue.ledger.bucket.fresh").counter().count());
    }

    @Test
    void fusedViewRejectsRoutedSourcesAndConnectionsOutsideTheLocalTransaction() throws Exception {
        assertFalse(store.singleMysql());
        mysql();
        when(source.getJdbcUrl()).thenReturn("jdbc:mysql:replication://host,other/coupon");
        assertFalse(store.singleMysql());
        when(source.getJdbcUrl()).thenReturn("jdbc:mysql://host,other/coupon");
        assertFalse(store.singleMysql());
        when(source.getJdbcUrl()).thenReturn("jdbc:mysql://127.0.0.1:3306/coupon?serverTimezone=Asia/Shanghai");
        assertTrue(store.singleMysql());
        when(statement.getConnection()).thenReturn(mock(Connection.class));
        assertThrows(IllegalStateException.class, () -> transactions.commit(() -> store.fusedBucketView(41L, List.of(17L))));
        verify(statement, never()).executeQuery();
        verify(connection).rollback();
    }

    @Test
    void bucketViewBindsBothTemplatePredicatesAndNeverTreatsMissingRowsAsValidTemplates() throws Exception {
        mysql();
        var buyers = List.of(17L, 19L);
        assertThrows(IllegalStateException.class, () -> store.bucketView(41L, buyers));
        ResultSet rows = mock();
        when(statement.executeQuery()).thenReturn(rows);
        var view = transactions.commit(() -> store.bucketView(41L, buyers));
        assertEquals(new CouponIssueBatchStore.BucketView(null, false), view);
        verify(statement).setLong(1, 41L);
        verify(statement).setLong(2, 17L);
        verify(statement).setLong(3, 19L);
        verify(statement).setLong(4, 41L);
        assertEquals(0, registry.get("mall.coupon.issue.ledger.bucket.fresh").counter().count());
    }

    @Test
    void bucketViewCannotTurnAnUnknownHistoryMarkerIntoZeroPriorIssues() throws Exception {
        mysql();
        ResultSet rows = mock();
        when(statement.executeQuery()).thenReturn(rows);
        when(rows.next()).thenReturn(true);
        when(rows.getInt("buyer_history")).thenReturn(0, -1, 2);
        when(rows.wasNull()).thenReturn(true, false);
        for (int i = 0; i < 3; i++) {
            assertThrows(org.springframework.dao.DataIntegrityViolationException.class,
                    () -> transactions.commit(() -> store.bucketView(41L, List.of(17L))));
        }
        assertEquals(0, registry.get("mall.coupon.issue.ledger.bucket.fresh").counter().count());
    }

    @Test
    void bucketViewReadsAllTemplateFieldsDirectlyAndCountsFreshViews() throws Exception {
        mysql();
        ResultSet rows = mock();
        var start = java.time.LocalDateTime.of(2026, 1, 1, 0, 0);
        var end = start.plusDays(7);
        when(statement.executeQuery()).thenReturn(rows);
        when(rows.next()).thenReturn(true, false);
        when(rows.getInt("buyer_history")).thenReturn(0);
        when(rows.getObject(1, Long.class)).thenReturn(41L);
        when(rows.getObject(2, Long.class)).thenReturn(9L);
        when(rows.getString(3)).thenReturn("direct");
        when(rows.getObject(4, Integer.class)).thenReturn(1);
        when(rows.getBigDecimal(5)).thenReturn(new java.math.BigDecimal("5.00"));
        when(rows.getBigDecimal(6)).thenReturn(new java.math.BigDecimal("10.00"));
        when(rows.getBigDecimal(7)).thenReturn(new java.math.BigDecimal("20.00"));
        when(rows.getObject(8, Integer.class)).thenReturn(0);
        when(rows.getString(9)).thenReturn("SKU-1");
        when(rows.getObject(10, Integer.class)).thenReturn(100);
        when(rows.getObject(11, Integer.class)).thenReturn(10);
        when(rows.getObject(12, Integer.class)).thenReturn(2);
        when(rows.getObject(13, Integer.class)).thenReturn(5);
        when(rows.getObject(14, java.time.LocalDateTime.class)).thenReturn(start);
        when(rows.getObject(15, java.time.LocalDateTime.class)).thenReturn(end);
        when(rows.getObject(16, Integer.class)).thenReturn(1);
        when(rows.getObject(17, java.time.LocalDateTime.class)).thenReturn(start);
        when(rows.getObject(18, java.time.LocalDateTime.class)).thenReturn(start);
        var view = transactions.commit(() -> store.bucketView(41L, List.of(17L)));
        assertFalse(view.history());
        assertEquals(41L, view.template().getId());
        assertEquals(9L, view.template().getMerchantId());
        assertEquals("direct", view.template().getName());
        assertEquals("SKU-1", view.template().getProductCode());
        assertEquals(100, view.template().getTotal());
        assertEquals(2, view.template().getPerUserLimit());
        assertEquals(start, view.template().getStartTime());
        assertEquals(end, view.template().getEndTime());
        assertEquals(1, registry.get("mall.coupon.issue.ledger.bucket.fresh").counter().count());
    }

    @Test
    void bucketPositionsUseTheOwningTransactionAndRetainAllMaximumOrdinals() throws Exception {
        mysql();
        var buyers = List.of(17L, 19L);
        assertThrows(IllegalStateException.class, () -> store.bucketPositions(41L, buyers));
        ResultSet rows = mock();
        when(statement.executeQuery()).thenReturn(rows);
        when(rows.next()).thenReturn(true, true, false);
        when(rows.getObject("user_id", Long.class)).thenReturn(19L, 17L);
        when(rows.getObject("ordinal_value", Long.class)).thenReturn(4L, 3L);
        var positions = transactions.commit(() -> store.bucketPositions(41L, buyers));
        assertEquals(2, positions.size());
        assertEquals(19, positions.get(0).userId());
        assertEquals(3, positions.get(1).total());
        verify(statement).setLong(1, 41L);
        verify(statement).setLong(2, 17L);
        verify(statement).setLong(3, 19L);
        assertEquals(1, registry.get("mall.coupon.issue.ledger.bucket.reads").counter().count());
    }

    @Test
    void bucketPositionsRejectForeignAndDuplicateUsersAndInvalidOrdinals() throws Exception {
        mysql();
        ResultSet rows = mock();
        when(statement.executeQuery()).thenReturn(rows);
        when(rows.next()).thenReturn(true);
        when(rows.getObject("user_id", Long.class)).thenReturn(5L, 17L, 17L, 17L, 17L).thenReturn(null);
        when(rows.getObject("ordinal_value", Long.class)).thenReturn(1L, 0L, 1L, 1L).thenReturn(null);
        for (int i = 0; i < 5; i++) {
            assertThrows(org.springframework.dao.DataIntegrityViolationException.class,
                    () -> transactions.commit(() -> store.bucketPositions(41L, List.of(17L))));
        }
    }

    @Test
    void quotaBindsTheLockedTemplateTwiceAndKeepsThePendingAggregateSeparate() throws Exception {
        mysql();
        var buyers = List.of(51L, 52L);
        assertThrows(IllegalStateException.class, () -> store.quota(17, buyers));
        assertThrows(IllegalArgumentException.class, () -> store.quota(17, List.of()));
        ResultSet result = mock();
        when(statement.executeQuery()).thenReturn(result);
        when(result.next()).thenReturn(true, true, false);
        when(result.getObject("user_id", Long.class)).thenReturn(null, 52L);
        when(result.getObject("last_ordinal", Long.class)).thenReturn(null, 3L);
        when(result.getObject("pending", Long.class)).thenReturn(9L).thenReturn(null);
        assertEquals(List.of(new BatchQuota(null, null, 9L), new BatchQuota(52L, 3L, null)),
                transactions.commit(() -> store.quota(17, buyers)));
        verify(statement).setLong(1, 17L);
        verify(statement).setLong(2, 17L);
        verify(statement).setLong(3, 51L);
        verify(statement).setLong(4, 52L);
        assertEquals(1, registry.get("mall.coupon.issue.ledger.summaries").counter().count());
    }

    @Test
    void confirmationReturnsTheActualMatchCountAndObservesBothCommitAndRollback() throws Exception {
        mysql();
        var ids = List.of(61L, 62L);
        var timers = new CouponIssueMetrics(registry);
        assertThrows(IllegalStateException.class, () -> store.confirm(17, ids));
        when(statement.executeUpdate()).thenReturn(1);
        assertThrows(IllegalStateException.class, () -> transactions.commit(() -> {
            timers.observeTransactionTail("confirmation_locked");
            if (store.confirm(17, ids) != ids.size()) {
                throw new IllegalStateException("partial");
            }
            return 1;
        }));
        verify(statement).setLong(1, 17L);
        verify(statement).setLong(2, 61L);
        verify(statement).setLong(3, 62L);
        verify(connection).rollback();
        transactions.commit(() -> {
            timers.observeTransactionTail("admission_locked");
            return 1;
        });
        assertEquals(1, registry.get("mall.coupon.issue.ledger.confirmations").counter().count());
        for (var phase : List.of("confirmation_locked", "admission_locked")) {
            assertEquals(1, registry.get("mall.coupon.issue.wait").tag("phase", phase).timer().count());
        }
    }

    @Test
    void confirmationWaitSeparatesHeadAcquisitionFromWaitingForAnEntireMergedBatch() {
        var timers = new CouponIssueMetrics(registry);
        timers.observeConfirmationWait(true, 3000000L);
        timers.observeConfirmationWait(true, 4000000L);
        timers.observeConfirmationWait(false, 11000000L);
        var leaders = registry.get("mall.coupon.issue.wait").tag("phase", "confirmation_turn").timer();
        var joined = registry.get("mall.coupon.issue.wait").tag("phase", "confirmation_join").timer();
        assertEquals(2, leaders.count());
        assertEquals(7.0, leaders.totalTime(java.util.concurrent.TimeUnit.MILLISECONDS));
        assertEquals(1, joined.count());
        assertEquals(11.0, joined.totalTime(java.util.concurrent.TimeUnit.MILLISECONDS));
    }

    @Test
    void deliveryLookupBindsIdsAndPreservesDeliveredAndPendingRecords() throws Exception {
        assertThrows(IllegalStateException.class, () -> store.deliveryEntries(List.of(61L)));
        mysql();
        assertThrows(IllegalStateException.class, () -> store.deliveryEntries(List.of()));
        assertThrows(IllegalStateException.class, () -> transactions.commit(() -> store.deliveryEntries(List.of(61L))));
        ResultSet result = mock();
        when(statement.executeQuery()).thenReturn(result);
        when(result.next()).thenReturn(true, true, false);
        when(result.getLong("claim_id")).thenReturn(62L, 61L);
        when(result.getLong("template_id")).thenReturn(17L);
        when(result.getLong("user_id")).thenReturn(52L, 51L);
        when(result.getObject("merchant_id", Long.class)).thenReturn(8L).thenReturn(null);
        when(result.getLong("user_ordinal")).thenReturn(2L, 1L);
        when(result.getString("payload")).thenReturn("{}", "{}");
        when(result.getString("request_key")).thenReturn("next-key", "same-key");
        when(result.getString("trace_id")).thenReturn("demo");
        when(result.getInt("attempts")).thenReturn(3, 0);
        when(result.getBoolean("delivered")).thenReturn(true, false);
        var delivered = new CouponIssue(62, 17, 52, 8L, "next-key", 2, "{}", "demo", 3, true);
        assertEquals(List.of(delivered, row), store.deliveryEntries(List.of(61L, 62L)));
        verify(statement).setLong(1, 61L);
        verify(statement).setLong(2, 62L);
        verify(connection).prepareStatement("SELECT " + com.mall.coupon.mapper.CouponIssueMapper.FIELDS
                + " FROM coupon_claim_issue WHERE claim_id IN (?,?)");
        assertEquals(2, registry.get("mall.coupon.issue.ledger.delivery.reads").counter().count());
    }

    @Test
    void lookupKeepsPairsAndReturnsAllDurableReceiptFields() throws Exception {
        mysql();
        ResultSet result = mock();
        when(statement.executeQuery()).thenReturn(result);
        when(result.next()).thenReturn(true, false);
        when(result.getLong("claim_id")).thenReturn(61L);
        when(result.getLong("template_id")).thenReturn(17L);
        when(result.getLong("user_id")).thenReturn(51L);
        when(result.getLong("user_ordinal")).thenReturn(1L);
        when(result.getString("payload")).thenReturn("{}");
        when(result.getString("request_key")).thenReturn("same-key");
        when(result.getString("trace_id")).thenReturn("demo");
        var keys = List.of(new RequestKey(51, "same-key"), new RequestKey(52, "different-key"));
        assertEquals(List.of(row), transactions.commit(() -> store.find(17, keys)));
        verify(statement).setLong(1, 17L);
        verify(statement).setLong(2, 51L);
        verify(statement).setString(3, "same-key");
        verify(statement).setLong(4, 52L);
        verify(statement).setString(5, "different-key");
        var sql = ArgumentCaptor.forClass(String.class);
        verify(connection).prepareStatement(sql.capture());
        assertFalse(sql.getValue().contains("same-key"));
        assertEquals(5L, sql.getValue().chars().filter(c -> c == '?').count());
        assertEquals(2, registry.get("mall.coupon.issue.ledger.lookups").counter().count());
    }

    @Test
    void bindsMultiRowIdentityWithoutStartingAnIndependentTransaction() throws Exception {
        mysql();
        var other = new CouponIssue(62, 17, 52, 8L, "second", 1, "{}", "other", 0, false);
        var rows = List.of(row, other);
        assertThrows(IllegalStateException.class, () -> store.insert(rows));
        when(statement.executeUpdate()).thenReturn(2);
        assertEquals(2, transactions.commit(() -> store.insert(rows)).intValue());
        verify(connection).commit();
        verify(statement).setLong(1, 61L);
        verify(statement).setObject(4, null);
        verify(statement).setString(5, "same-key");
        verify(statement).setLong(9, 62L);
        verify(statement).setObject(12, 8L);
        verify(statement).setString(13, "second");
        verify(statement).setString(15, "{}");
        verify(statement).setString(16, "other");
        assertEquals(2, registry.get("mall.coupon.issue.ledger.inserts").counter().count());
    }

    @Test
    void neverRunsOnUnresolvedRoutingOrAnotherConnection() throws Exception {
        assertFalse(store.enabled());
        assertThrows(IllegalArgumentException.class, () -> store.find(17, List.of()));
        assertThrows(IllegalArgumentException.class, () -> store.insert(List.of(row)));
        mysql();
        when(statement.getConnection()).thenReturn(mock(Connection.class));
        assertThrows(IllegalStateException.class, () -> transactions.commit(() -> store.insert(List.of(row))));
        verify(statement, never()).executeUpdate();
        verify(connection).rollback();
    }
}
