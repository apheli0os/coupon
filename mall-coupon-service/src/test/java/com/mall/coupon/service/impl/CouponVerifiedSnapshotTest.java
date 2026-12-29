package com.mall.coupon.service.impl;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.mall.common.message.CouponClaimMessage;
import com.mall.coupon.domain.entity.CouponTemplate;
import com.mall.coupon.domain.model.CouponIssue;
import com.mall.coupon.mapper.CouponIssueMapper;
import com.mall.coupon.service.impl.CouponIssueLedger.VerifiedSnapshots;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.mock.env.MockEnvironment;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.LongFunction;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class CouponVerifiedSnapshotTest {
    private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
    private final CouponIssueShardExecutor workers = new CouponIssueShardExecutor(2);
    private final CouponIssueMapper mapper = mock();
    private final CouponIssueWallet wallet = mock();
    private final CouponIssueSnapshot snapshots = spy(new CouponIssueSnapshot(new ObjectMapper().findAndRegisterModules()));
    private final CouponIssueMetrics metrics = new CouponIssueMetrics(registry);
    private final CouponIssueLedger ledger = spy(new CouponIssueLedger(mock(), mapper, wallet, mock(), snapshots,
            mock(), mock(), metrics, mock()));
    private final Map<Long, CouponIssue> database = new HashMap<>();
    private final Map<Long, CouponClaimMessage> materialized = new ConcurrentHashMap<>();

    @BeforeEach
    void setup() {
        doReturn((LongFunction<Integer>) buyer -> Math.floorMod(buyer, 2)).when(wallet).routes();
        when(mapper.entries(anyList())).thenAnswer(call -> call.<List<Long>>getArgument(0).stream().map(database::get).toList());
        doAnswer(call -> call.<List<Long>>getArgument(1).size()).when(ledger).confirm(eq(41L), anyList());
        doAnswer(call -> {
            for (var message : call.<List<CouponClaimMessage>>getArgument(0)) {
                materialized.put(message.getId(), message);
            }
            return null;
        }).when(wallet).materialize(anyList());
    }

    @AfterEach
    void close() {
        workers.close();
        registry.close();
    }

    private CouponIssueDelivery delivery(boolean reuse, boolean prefetch) {
        var service = new CouponIssueDelivery(ledger, wallet, snapshots, mock(), mock(), mock(), mock(), mapper,
                metrics, workers, prefetch);
        service.configureSnapshotReuse(reuse, registry);
        return service;
    }

    private CouponClaimMessage message(long id, boolean delivered) {
        return message(41, id, delivered);
    }

    private CouponClaimMessage message(long templateId, long id, boolean delivered) {
        var template = new CouponTemplate();
        template.setId(templateId);
        template.setType(1);
        template.setDiscountValue(new BigDecimal("1.20"));
        template.setName("test");
        template.setValidDays(2);
        var now = LocalDateTime.of(2026, 1, 1, 10, 30);
        template.setEndTime(now.plusDays(3));
        var message = CouponIssueSnapshot.create(template, id + 10, id, now, "sql-source");
        database.put(id, new CouponIssue(id, templateId, id + 10, null, "k" + id, 1, snapshots.encode(message),
                "sql-source", 0, delivered));
        message.setOriginTraceId("transport");
        return message;
    }

    private double total(String source) {
        return registry.get("mall.coupon.issue.wallet.snapshot").tag("source", source).counter().count();
    }

    @Test
    void mixedProofRequiresOneStoreAndAllIdentitiesBeforePublishingAnySnapshot() {
        var store = mock(CouponIssueBatchStore.class);
        when(store.enabled()).thenReturn(true);
        ledger.attachBatchStore(store);
        ledger.configureBatchQuota(new MockEnvironment().withProperty("mall.coupon.issue.prepared-delivery-read", "true"),
                registry);
        var one = message(41, 1, false);
        var two = message(42, 2, true);
        var groups = new java.util.TreeMap<Long, List<CouponClaimMessage>>();
        groups.put(41L, List.of(one));
        groups.put(42L, List.of(two));
        var proof = new VerifiedSnapshots();
        assertTrue(ledger.registeredTogether(groups, proof).isEmpty());
        when(store.sharesWallet(wallet)).thenReturn(true);
        TransactionSynchronizationManager.setActualTransactionActive(true);
        try {
            assertTrue(ledger.registeredTogether(groups, proof).isEmpty());
        } finally {
            TransactionSynchronizationManager.setActualTransactionActive(false);
        }
        verify(store, never()).deliveryEntries(anyList());
        var first = database.get(1L);
        var second = database.get(2L);
        var ids = List.of(1L, 2L);
        when(store.deliveryEntries(ids)).thenReturn(List.of(second, first));
        assertEquals(List.of(first, second), ledger.registeredTogether(groups, proof).orElseThrow());
        verify(store).deliveryEntries(ids);
        assertNotSame(one, proof.forWallet(List.of(first)).get(0));
        assertThrows(DataIntegrityViolationException.class, () -> proof.forWallet(List.of(second)));
        two.setDiscountValue(new BigDecimal("9.99"));
        var rejected = new VerifiedSnapshots();
        assertThrows(DataIntegrityViolationException.class, () -> ledger.registeredTogether(groups, rejected));
        assertThrows(DataIntegrityViolationException.class, () -> rejected.forWallet(List.of(first)));
        two.setId(1L);
        assertThrows(DataIntegrityViolationException.class, () -> ledger.registeredTogether(groups, rejected));
        verify(store, times(2)).deliveryEntries(ids);
    }

    @Test
    void usesTheVerifiedDatabaseObjectAndNeverTheIncomingMessage() {
        var request = message(1, false);
        var replay = message(3, true);
        delivery(true, false).consume(List.of(request, replay, request), true);
        verify(snapshots).decode(database.get(1L));
        verify(snapshots).decode(database.get(3L));
        assertEquals(1, materialized.size());
        assertNotSame(request, materialized.get(1L));
        assertEquals("sql-source", materialized.get(1L).getOriginTraceId());
        assertEquals(1, total("verified"));
        assertEquals(0, total("decoded"));
        verify(ledger).confirm(41L, List.of(1L));
    }

    @Test
    void ordinaryDeliveryStillDecodesAfreshAndRecoveryCannotUseAnotherAttempt() {
        var request = message(1, false);
        var service = delivery(false, false);
        service.consume(List.of(request), true);
        verify(snapshots, times(2)).decode(database.get(1L));
        var first = materialized.get(1L);
        service.configureSnapshotReuse(true, registry);
        service.recover(List.of(database.get(1L)));
        verify(snapshots, times(3)).decode(database.get(1L));
        assertNotSame(first, materialized.get(1L));
        assertEquals(2, total("decoded"));
        assertEquals(0, total("verified"));
    }

    @Test
    void sharedPrefetchVerifiesEachSnapshotOnceBeforeParallelShardWork() {
        var one = message(1, false);
        var two = message(2, false);
        var three = message(3, false);
        delivery(true, true).consume(List.of(one, two, three), true);
        verify(mapper).entries(List.of(1L, 3L, 2L));
        verify(wallet, times(2)).materialize(anyList());
        assertEquals(3, total("verified"));
        assertEquals(3, materialized.size());
        for (var row : database.values()) {
            verify(snapshots).decode(row);
            assertEquals(row.userId(), materialized.get(row.claimId()).getUserId());
        }
    }

    @Test
    void failedValidationPublishesNoPartialEvidenceAndTheSplitReloadsGoodClaims() {
        var one = message(1, false);
        var three = message(3, false);
        three.setDiscountValue(new BigDecimal("99.00"));
        var batch = List.of(one, three);
        var partial = new VerifiedSnapshots();
        assertThrows(DataIntegrityViolationException.class, () -> ledger.registered(41L, batch, partial));
        assertThrows(DataIntegrityViolationException.class, () -> partial.forWallet(List.of(database.get(1L))));
        assertThrows(DataIntegrityViolationException.class, () -> delivery(true, false).consume(batch, true));
        assertEquals(1, total("verified"));
        assertTrue(materialized.containsKey(1L));
        assertEquals(1, materialized.size());
        verify(ledger, never()).confirm(41L, List.of(3L));
        verify(snapshots, times(3)).decode(database.get(1L));
    }

    @Test
    void boundDeliveryOrdersByMessageAndRejectsMissingAndConflictingSnapshots() {
        var env = new MockEnvironment().withProperty("mall.coupon.issue.prepared-delivery-read", "true");
        var store = mock(CouponIssueBatchStore.class);
        when(store.enabled()).thenReturn(true);
        ledger.attachBatchStore(store);
        ledger.configureBatchQuota(env, registry);
        var first = message(1, false);
        var last = message(3, true);
        var a = database.get(1L);
        var b = database.get(3L);
        var requests = List.of(first, last, first);
        when(store.deliveryEntries(List.of(1L, 3L))).thenReturn(List.of(b, a)).thenReturn(List.of(a)).thenReturn(List.of(a, b));
        var proof = new VerifiedSnapshots();
        assertEquals(List.of(a, b), ledger.registered(41, requests, proof));
        assertEquals(1, proof.forWallet(List.of(a)).size());
        assertThrows(DataIntegrityViolationException.class, () -> proof.forWallet(List.of(b)));
        var incomplete = new VerifiedSnapshots();
        assertThrows(DataIntegrityViolationException.class, () -> ledger.registered(41, requests, incomplete));
        assertThrows(DataIntegrityViolationException.class, () -> incomplete.forWallet(List.of(a)));
        last.setDiscountValue(new BigDecimal("88.00"));
        assertThrows(DataIntegrityViolationException.class, () -> ledger.registered(41, requests, null));
        verify(mapper, never()).entries(anyList());
    }

    @Test
    void originalReaderRemainsForDefaultsTransactionsAndShardedDelivery() {
        var store = mock(CouponIssueBatchStore.class);
        when(store.enabled()).thenReturn(true);
        ledger.attachBatchStore(store);
        var requests = List.of(message(1, false));
        var expected = List.of(database.get(1L));
        assertEquals(expected, ledger.registered(41, requests));
        var env = new MockEnvironment().withProperty("mall.coupon.issue.prepared-delivery-read", "true");
        ledger.configureBatchQuota(env, registry);
        TransactionSynchronizationManager.setActualTransactionActive(true);
        try {
            assertEquals(expected, ledger.registered(41, requests));
        } finally {
            TransactionSynchronizationManager.setActualTransactionActive(false);
        }
        env.setActiveProfiles("sharding");
        ledger.configureBatchQuota(env, registry);
        assertEquals(expected, ledger.registered(41, requests));
        verify(mapper, times(3)).entries(List.of(1L));
        verify(store, never()).deliveryEntries(anyList());
    }

    @Test
    void proofIsBoundToTheActualRowInstanceNotJustItsIdOrValue() {
        var request = message(1, false);
        var rows = new VerifiedSnapshots();
        var original = ledger.registered(41, List.of(request), rows).get(0);
        message(1, false);
        var another = database.get(1L);
        assertEquals(original, another);
        assertNotSame(original, another);
        assertThrows(DataIntegrityViolationException.class, () -> rows.forWallet(List.of(another)));
        assertEquals(1, rows.forWallet(List.of(original)).size());
    }

    @Test
    void fastDecodeHandlesIsoSpaceArrayAndStringLongPayloadsAndRejectsCorruption() {
        var springMapper = new ObjectMapper().findAndRegisterModules()
                .disable(com.fasterxml.jackson.databind.SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
        var module = new com.fasterxml.jackson.databind.module.SimpleModule();
        module.addSerializer(Long.class, com.fasterxml.jackson.databind.ser.std.ToStringSerializer.instance);
        module.addSerializer(Long.TYPE, com.fasterxml.jackson.databind.ser.std.ToStringSerializer.instance);
        springMapper.registerModule(module);
        var fastSnapshots = new CouponIssueSnapshot(springMapper);
        var template = new CouponTemplate();
        template.setId(41L);
        template.setMerchantId(99L);
        template.setType(2);
        template.setDiscountValue(new BigDecimal("12.50"));
        template.setMaxDiscountAmount(new BigDecimal("50.00"));
        template.setThreshold(new BigDecimal("100.00"));
        template.setName("春促\"优惠券\"");
        template.setProductCode("SKU-1");
        template.setValidDays(3);
        var now = LocalDateTime.of(2026, 12, 29, 13, 33, 12);
        template.setEndTime(now.plusDays(10));
        var created = CouponIssueSnapshot.create(template, 1001L, 9000000000000000123L, now, "trace-fast");
        String encoded = fastSnapshots.encode(created);
        var row = new CouponIssue(9000000000000000123L, 41L, 1001L, 99L, "k1", 1L, encoded, "trace-fast", 0, false);
        var decoded = fastSnapshots.decode(row);
        assertEquals(created, decoded);

        String spaceDate = encoded.replace("T13:", " 13:");
        var spaceRow = new CouponIssue(9000000000000000123L, 41L, 1001L, 99L, "k1", 1L, spaceDate, "trace-fast", 0, false);
        assertEquals(created, fastSnapshots.decode(spaceRow));

        var wrongOwner = new CouponIssue(9000000000000000123L, 41L, 1002L, 99L, "k1", 1L, encoded, "trace-fast", 0, false);
        assertThrows(DataIntegrityViolationException.class, () -> fastSnapshots.decode(wrongOwner));

        var malformed = new CouponIssue(9000000000000000123L, 41L, 1001L, 99L, "k1", 1L, "{broken", "trace-fast", 0, false);
        assertThrows(DataIntegrityViolationException.class, () -> fastSnapshots.decode(malformed));
    }

    @Test
    void historicalArrayDatesRespectConfiguredPrecisionAndIdentity() throws Exception {
        for (boolean nanos : List.of(true, false)) {
            var mapper = new ObjectMapper().findAndRegisterModules()
                    .configure(com.fasterxml.jackson.databind.SerializationFeature.WRITE_DATE_TIMESTAMPS_AS_NANOSECONDS, nanos)
                    .configure(com.fasterxml.jackson.databind.DeserializationFeature.READ_DATE_TIMESTAMPS_AS_NANOSECONDS, nanos);
            var message = new CouponClaimMessage();
            message.setId(10L);
            message.setTemplateId(41L);
            message.setUserId(18L);
            message.setMerchantId(99L);
            message.setCreateTime(LocalDateTime.of(2026, 12, 29, 11, 22, 33, 456_000_000));
            String payload = mapper.writeValueAsString(message);
            var row = new CouponIssue(10L, 41L, 18L, 99L, "k1", 1L, payload, "trace", 0, false);
            assertEquals(message, new CouponIssueSnapshot(mapper).decode(row));
        }
    }

    @Test
    void duplicateNullOwnerCannotRetainAnEarlierValue() {
        var mapper = new ObjectMapper().findAndRegisterModules();
        String payload = "{\"id\":10,\"templateId\":41,\"merchantId\":99,\"userId\":18,\"userId\":null}";
        var row = new CouponIssue(10L, 41L, 18L, 99L, "k1", 1L, payload, "trace", 0, false);
        assertThrows(DataIntegrityViolationException.class, () -> new CouponIssueSnapshot(mapper).decode(row));
    }

    @Test
    void fastEncodeMatchesObjectMapperAcrossEscapesNullsAndSubSecondFallback() throws Exception {
        var springMapper = new ObjectMapper().findAndRegisterModules()
                .disable(com.fasterxml.jackson.databind.SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
        var module = new com.fasterxml.jackson.databind.module.SimpleModule();
        module.addSerializer(Long.class, com.fasterxml.jackson.databind.ser.std.ToStringSerializer.instance);
        module.addSerializer(Long.TYPE, com.fasterxml.jackson.databind.ser.std.ToStringSerializer.instance);
        springMapper.registerModule(module);
        var fastSnapshots = new CouponIssueSnapshot(springMapper);
        var template = new CouponTemplate();
        template.setId(41L);
        template.setType(1);
        template.setDiscountValue(new BigDecimal("5.00"));
        template.setName("a\"b\\c\nd\te\u0007");
        template.setValidDays(2);
        var now = LocalDateTime.of(2026, 12, 29, 13, 33, 12);
        template.setEndTime(now.plusDays(5));
        var created = CouponIssueSnapshot.create(template, 1001L, 9000000000000000123L, now, "trace-esc");
        String fastJson = fastSnapshots.encode(created);
        assertEquals(springMapper.readTree(springMapper.writeValueAsString(created)), springMapper.readTree(fastJson));
        assertEquals(created, springMapper.readValue(fastJson, CouponClaimMessage.class));

        created.setCreateTime(now.withNano(123_000_000));
        String fallbackJson = fastSnapshots.encode(created);
        assertEquals(springMapper.readTree(springMapper.writeValueAsString(created)), springMapper.readTree(fallbackJson));
    }
}
