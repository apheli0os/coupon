package com.mall.coupon.service.impl;

import com.mall.coupon.domain.entity.CouponTemplate;
import com.mall.coupon.domain.vo.CouponClaimReceipt;
import com.mall.common.exception.BizException;
import com.mall.common.message.RedisWalletTask;
import com.mall.coupon.mapper.CouponIssueMapper.RequestKey;
import com.mall.coupon.service.impl.CouponIssueLedger.Request;
import com.mall.coupon.service.impl.RedisCouponGrants.Grant;
import com.mall.coupon.service.impl.RedisCouponWalletRows.WalletCheck;
import com.mall.coupon.service.impl.RedisCouponWalletRows.WalletRow;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import jdk.jfr.Recording;
import jdk.jfr.consumer.RecordingFile;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.kafka.support.SendResult;
import org.springframework.mock.env.MockEnvironment;
import org.springframework.transaction.TransactionSystemException;

import java.nio.file.Path;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

class RedisCouponWalletTest {
    private final CouponTemplate template = new CouponTemplate();
    private final RedisCouponGrants grants = mock();
    private final RedisCouponWalletRows rows = mock();
    private final ObjectProvider<CouponDeliverySignals> signals = mock();

    private final SimpleMeterRegistry meters = new SimpleMeterRegistry();

    @AfterEach
    void closeMeters() {
        meters.close();
    }

    RedisCouponWalletTest() {
        template.setId(51L);
        template.setMerchantId(9L);
        template.setEndTime(LocalDateTime.now().plusDays(1));
        template.setValidDays(1);
    }

    @Test
    void duplicateTicketsShareOneWalletWriteAndTailKeepsItsRefusal() {
        var requests = List.of(new Request(1, "Key", "one"), new Request(1, "Key", "two"), new Request(2, "tail", "three"));
        var grant = live(1, "Key", 101);
        when(grants.allocate(template, requests)).thenReturn(List.of("NEW:101:1", "101:1", "SOLD_OUT"));
        when(grants.grant(1, "Key", "101:1")).thenReturn(grant);
        var wallet = new RedisCouponWallet(mock(), grants, rows, signals, meters);
        var outcomes = wallet.accept(template, requests);
        assertEquals(CouponClaimReceipt.of(101, true), outcomes.get(0).result().walletReceipt());
        assertEquals(outcomes.get(0).result().walletReceipt(), outcomes.get(1).result().walletReceipt());
        assertEquals(CouponClaimReceipt.rejected(1004), outcomes.get(2).result().walletReceipt());
        var path = org.mockito.Mockito.inOrder(rows, grants);
        path.verify(rows).persist(template, List.of(grant));
        path.verify(grants).acknowledge(template, List.of(grant));
        verify(grants, never()).grant(1, "Key", "NEW:101:1");
        verifyNoMoreInteractions(rows);
    }

    @Test
    void verifiedAmbiguousCommitClearsPendingEvenWhenNotificationFails() {
        var request = new Request(1, "key", "trace");
        var grant = live(1, "key", 101);
        when(grants.allocate(template, List.of(request))).thenReturn(List.of("NEW:101:1"));
        when(grants.grant(1, "key", "101:1")).thenReturn(grant);
        doThrow(new TransactionSystemException("unconfirmed commit")).when(rows).persist(template, List.of(grant));
        var check = mock(WalletCheck.class);
        when(rows.inspect(template, List.of(grant))).thenReturn(check);
        when(check.receipt(template, grant)).thenReturn(CouponClaimReceipt.of(101, true));
        when(rows.lookup(template, 1, "key")).thenReturn(CouponClaimReceipt.of(101, true));
        var notifier = mock(CouponDeliverySignals.class);
        when(signals.getIfAvailable()).thenReturn(notifier);
        doThrow(new IllegalStateException("notification failed")).when(notifier).afterWalletCommit(51L, List.of(grant));
        var wallet = new RedisCouponWallet(mock(), grants, rows, signals, meters);
        assertEquals(CouponClaimReceipt.of(101, true), wallet.accept(template, List.of(request)).get(0).result().walletReceipt());
        assertEquals(CouponClaimReceipt.of(101, true), wallet.lookup(template, 1, "key"));
        var writes = org.mockito.Mockito.inOrder(rows, notifier, grants);
        writes.verify(rows).persist(template, List.of(grant));
        writes.verify(rows).inspect(template, List.of(grant));
        writes.verify(notifier).afterWalletCommit(51L, List.of(grant));
        writes.verify(grants).acknowledge(template, List.of(grant));
        writes.verify(rows).lookup(template, 1, "key");
        verifyNoMoreInteractions(rows);
        verify(grants).lookup(template, 1, "key");
        assertEquals(1, metric("notification_unconfirmed"));
    }

    @Test
    void unconfirmedAllocationAndExpediteCannotCreateASecondGrant() {
        var request = new Request(1, "key", "trace");
        var original = new RequestKey(1, "key");
        when(grants.allocate(template, List.of(request))).thenThrow(new IllegalStateException("missing Redis reply"));
        when(rows.lookup(template, List.of(original))).thenReturn(Map.of(), Map.of(original, new WalletRow(101, 9L)));
        when(grants.lookup(template, 1, "missing")).thenReturn(RedisCouponGrants.ABSENT);
        var wallet = new RedisCouponWallet(mock(), grants, rows, signals, meters);
        assertEquals(CouponClaimReceipt.unknown(), wallet.accept(template, List.of(request)).get(0).result().walletReceipt());
        assertEquals(CouponClaimReceipt.of(101, true), wallet.accept(template, List.of(request)).get(0).result().walletReceipt());
        assertNull(wallet.expedite(template, 1, "missing", true, snapshot -> {
            throw new AssertionError("Missing grant reached order eligibility");
        }));
        verify(grants, times(2)).allocate(template, List.of(request));
        verify(rows, never()).persist(any(), anyList());
    }

    @Test
    void mixedBatchDoesNotRewriteACommittedKeyOrRegressItAfterAnotherKeyFails() {
        var first = live(1, "first", 101);
        var second = live(2, "second", 102);
        var third = live(3, "third", 103);
        var requests = List.of(new Request(1, "first", "one"), new Request(2, "second", "two"),
                new Request(3, "third", "three"));
        when(grants.allocate(template, requests)).thenReturn(List.of("101:1", "NEW:102:2", "NEW:103:3"));
        when(grants.grant(1, "first", "101:1")).thenReturn(first);
        when(grants.grant(2, "second", "102:2")).thenReturn(second);
        when(grants.grant(3, "third", "103:3")).thenReturn(third);
        when(rows.lookup(template, List.of(first.identity())))
                .thenReturn(Map.of(first.identity(), new WalletRow(101, 9L)));
        doThrow(new TransactionSystemException("batch write unconfirmed")).when(rows).persist(template, List.of(second, third));
        var check = mock(WalletCheck.class);
        when(rows.inspect(template, List.of(second, third))).thenReturn(check);
        when(check.receipt(template, second)).thenReturn(CouponClaimReceipt.of(102, false));
        when(check.receipt(template, third)).thenReturn(CouponClaimReceipt.of(103, true));
        var wallet = new RedisCouponWallet(mock(), grants, rows, signals, meters);
        var outcomes = wallet.accept(template, requests);
        assertEquals(CouponClaimReceipt.of(101, true), outcomes.get(0).result().walletReceipt());
        assertEquals(CouponClaimReceipt.of(102, false), outcomes.get(1).result().walletReceipt());
        assertEquals(CouponClaimReceipt.of(103, true), outcomes.get(2).result().walletReceipt());
        var writes = org.mockito.Mockito.inOrder(rows);
        writes.verify(rows).lookup(template, List.of(first.identity()));
        writes.verify(rows).persist(template, List.of(second, third));
        writes.verify(rows).inspect(template, List.of(second, third));
        verifyNoMoreInteractions(rows);
        verify(grants).acknowledge(template, List.of(first));
        verify(grants).acknowledge(template, List.of(third));
        verify(grants, never()).acknowledge(template, List.of(second));
    }

    @Test
    void walletConflictAffectsOnlyTheKeyWithTheWrongCouponOrMerchant() {
        var first = live(1, "first", 101);
        var second = live(2, "second", 102);
        var third = live(3, "third", 103);
        var requests = List.of(new Request(1, "first", "one"), new Request(2, "second", "two"),
                new Request(3, "third", "three"));
        when(grants.allocate(template, requests)).thenReturn(List.of("101:1", "102:2", "NEW:103:3"));
        when(grants.grant(1, "first", "101:1")).thenReturn(first);
        when(grants.grant(2, "second", "102:2")).thenReturn(second);
        when(grants.grant(3, "third", "103:3")).thenReturn(third);
        when(rows.lookup(template, List.of(first.identity(), second.identity())))
                .thenReturn(Map.of(first.identity(), new WalletRow(109, 9L), second.identity(), new WalletRow(102, 99L)));
        var wallet = new RedisCouponWallet(mock(), grants, rows, signals, meters);
        var outcomes = wallet.accept(template, requests);
        assertEquals(409, assertThrows(BizException.class, outcomes.get(0)::result).getCode());
        assertEquals(409, assertThrows(BizException.class, outcomes.get(1)::result).getCode());
        assertEquals(CouponClaimReceipt.of(103, true), outcomes.get(2).result().walletReceipt());
        verify(rows).persist(template, List.of(third));
        verify(grants).acknowledge(template, List.of(third));
    }

    @Test
    void committedLookupChecksAnAvailableGrantIdentityAndSurvivesRedisUnavailability() {
        var grant = live(1, "key", 101);
        when(rows.lookup(template, 1, "key")).thenReturn(CouponClaimReceipt.of(109, true));
        when(grants.lookup(template, 1, "key")).thenReturn("101:1").thenThrow(new IllegalStateException("unavailable"));
        when(grants.grant(1, "key", "101:1")).thenReturn(grant);
        var wallet = new RedisCouponWallet(mock(), grants, rows, signals, meters);
        assertEquals(409, assertThrows(BizException.class, () -> wallet.lookup(template, 1, "key")).getCode());
        assertEquals(CouponClaimReceipt.of(109, true), wallet.lookup(template, 1, "key"));
    }

    @Test
    void expiredRecoveryKeepsAnExceptionForOnlyTheUncommittedGrant() {
        var first = new Grant(1, "first", 101, LocalDateTime.now().minusDays(2));
        var second = new Grant(2, "second", 102, LocalDateTime.now().minusDays(2));
        var templates = mock(com.mall.coupon.mapper.CouponTemplateMapper.class);
        when(templates.findReadOnly(51)).thenReturn(template);
        template.setRedisIssueEpoch("epoch");
        when(grants.dueTemplates()).thenReturn(List.of(51L), List.of());
        when(grants.pending(template)).thenReturn(List.of(first, second));
        when(rows.lookup(template, List.of(first.identity(), second.identity())))
                .thenReturn(Map.of(first.identity(), new WalletRow(101, 9L)));
        when(rows.inspect(template, List.of(second))).thenReturn(new WalletCheck(Map.of(), Map.of(), LocalDateTime.now()));
        when(rows.lookup(template, 1, "first")).thenReturn(CouponClaimReceipt.of(101, true));
        when(grants.lookup(template, 2, "second")).thenReturn("EXPIRED:102:2");
        when(grants.grant(2, "second", "EXPIRED:102:2")).thenReturn(second);
        var wallet = new RedisCouponWallet(templates, grants, rows, signals, meters);
        wallet.recover();
        wallet.recover();
        assertEquals(CouponClaimReceipt.of(101, true), wallet.lookup(template, 1, "first"));
        assertEquals(CouponClaimReceipt.expiredUndelivered(102), wallet.lookup(template, 2, "second"));
        assertEquals(CouponClaimReceipt.expiredUndelivered(102), wallet.expedite(template, 2, "second", true,
                snapshot -> { throw new AssertionError("Expired grant reached order validation"); }));
        verify(grants).pending(template);
        verify(grants).acknowledge(template, List.of(first));
        verify(grants).expire(template, second);
        verify(rows, never()).persist(any(), anyList());
    }

    @Test
    void deadlineCrossingDuringTheBatchCanBeProvedWithoutReportingDelivery() {
        var grant = live(1, "last", 101);
        var request = new Request(1, "last", "one");
        when(grants.allocate(template, List.of(request))).thenReturn(List.of("NEW:101:1"));
        when(grants.grant(1, "last", "101:1")).thenReturn(grant);
        doThrow(new RedisCouponWalletRows.DeadlineReached()).when(rows).persist(template, List.of(grant));
        when(rows.inspect(template, List.of(grant))).thenReturn(new WalletCheck(Map.of(), Map.of(), template.getEndTime()));
        var wallet = new RedisCouponWallet(mock(), grants, rows, signals, meters);
        assertEquals(CouponClaimReceipt.expiredUndelivered(101),
                wallet.accept(template, List.of(request)).get(0).result().walletReceipt());
        verify(rows, never()).lookup(any(), anyList());
        verify(grants).expire(template, grant);
        verify(grants, never()).acknowledge(template, List.of(grant));
    }

    @Test
    void unknownExpediteWaitsAndLiveExpediteOnlyPersistsTheExistingGrant() {
        var grant = live(1, "key", 101);
        when(grants.lookup(template, 1, "key")).thenReturn(RedisCouponGrants.UNKNOWN, "101:1");
        when(grants.grant(1, "key", "101:1")).thenReturn(grant);
        var checked = new java.util.ArrayList<Long>();
        var wallet = new RedisCouponWallet(mock(), grants, rows, signals, meters);
        assertEquals(CouponClaimReceipt.unknown(),
                wallet.expedite(template, 1, "key", true, snapshot -> checked.add(snapshot.getId())));
        assertEquals(CouponClaimReceipt.of(101, true),
                wallet.expedite(template, 1, "key", true, snapshot -> checked.add(snapshot.getId())));
        assertEquals(List.of(101L), checked);
        verify(rows, times(2)).lookup(template, 1, "key");
        verify(rows, never()).lookup(any(), anyList());
        verify(rows).persist(template, List.of(grant));
        verify(grants, never()).allocate(any(), anyList());
    }

    @Test
    void duplicateRollsBackWholeStatementAndRetriesOnlyMissingGrantsTogether() {
        var requests = List.of(new Request(1, "one", "a"), new Request(2, "two", "b"),
                new Request(3, "three", "c"), new Request(4, "four", "d"));
        var first = live(1, "one", 101);
        var second = live(2, "two", 102);
        var third = live(3, "three", 103);
        var fourth = live(4, "four", 104);
        var batch = List.of(first, second, third, fourth);
        when(grants.allocate(template, requests)).thenReturn(List.of("NEW:101:1", "NEW:102:1", "NEW:103:1", "NEW:104:1"));
        for (var grant : batch) {
            when(grants.grant(grant.buyer(), grant.key(), grant.id() + ":1")).thenReturn(grant);
        }
        doThrow(new DuplicateKeyException("raced")).when(rows).persist(template, batch);
        var check = mock(WalletCheck.class);
        when(rows.inspect(template, batch)).thenReturn(check);
        when(check.receipt(template, first)).thenReturn(CouponClaimReceipt.of(101, false));
        when(check.receipt(template, second)).thenReturn(CouponClaimReceipt.of(102, true));
        when(check.receipt(template, third)).thenThrow(new DataIntegrityViolationException("wrong buyer"));
        when(check.receipt(template, fourth)).thenReturn(CouponClaimReceipt.of(104, false));

        var wallet = new RedisCouponWallet(mock(), grants, rows, signals, meters);
        var results = wallet.accept(template, requests);
        assertEquals(CouponClaimReceipt.of(101, true), results.get(0).result().walletReceipt());
        assertEquals(CouponClaimReceipt.of(102, true), results.get(1).result().walletReceipt());
        assertEquals(409, assertThrows(BizException.class, results.get(2)::result).getCode());
        assertEquals(CouponClaimReceipt.of(104, true), results.get(3).result().walletReceipt());
        var calls = org.mockito.Mockito.inOrder(rows);
        calls.verify(rows).persist(template, batch);
        calls.verify(rows).inspect(template, batch);
        calls.verify(rows).persist(template, List.of(first, fourth));
        verifyNoMoreInteractions(rows);
        verify(grants).acknowledge(template, List.of(second));
        verify(grants).acknowledge(template, List.of(first, fourth));
        verify(grants).allocate(template, requests);
    }

    @Test
    void oneElapsedGrantCannotExpireTheWholeBatchOrExtendADeadline() {
        template.setEndTime(LocalDateTime.now().plusDays(4));
        var now = LocalDateTime.now().withNano(0);
        var early = new Grant(1, "early", 101, now.minusHours(23));
        var later = new Grant(2, "later", 102, now);
        var requests = List.of(new Request(1, "early", "a"), new Request(2, "later", "b"));
        var batch = List.of(early, later);
        when(grants.allocate(template, requests)).thenReturn(List.of("101:1", "NEW:102:2"));
        when(grants.grant(1, "early", "101:1")).thenReturn(early);
        when(grants.grant(2, "later", "102:2")).thenReturn(later);
        doThrow(new RedisCouponWalletRows.DeadlineReached()).when(rows).persist(template, batch);
        when(rows.inspect(template, batch)).thenReturn(new WalletCheck(Map.of(), Map.of(), now.plusHours(1)));
        var wallet = new RedisCouponWallet(mock(), grants, rows, signals, meters);
        var results = wallet.accept(template, requests);
        assertEquals(CouponClaimReceipt.expiredUndelivered(101), results.get(0).result().walletReceipt());
        assertEquals(CouponClaimReceipt.of(102, true), results.get(1).result().walletReceipt());
        verify(rows).persist(template, List.of(later));
        verify(grants).expire(template, early);
        verify(grants).acknowledge(template, List.of(later));
    }

    @Test
    void unconfirmedWriteAndUnavailablePrimaryNeverSignalDelivery() {
        var request = new Request(1, "key", "trace");
        var grant = live(1, "key", 101);
        when(grants.allocate(template, List.of(request))).thenReturn(List.of("NEW:101:1"));
        when(grants.grant(1, "key", "101:1")).thenReturn(grant);
        doThrow(new TransactionSystemException("commit lost")).when(rows).persist(template, List.of(grant));
        when(rows.inspect(template, List.of(grant))).thenThrow(new TransactionSystemException("unavailable"));
        var wallet = new RedisCouponWallet(mock(), grants, rows, signals, meters);
        var reply = wallet.accept(template, List.of(request)).get(0).result().walletReceipt();
        assertEquals(CouponClaimReceipt.of(101, false), reply);
        verify(rows).persist(template, List.of(grant));
        verifyNoInteractions(signals);
        verify(grants, never()).acknowledge(any(), anyList());
        verify(grants, never()).expire(any(), any());
    }

    @Test
    void failedReplayLookupKeepsKnownNumbersWithoutPerKeyQueries() {
        var requests = List.of(new Request(1, "one", "a"), new Request(2, "two", "b"));
        var grant = live(1, "one", 101);
        when(grants.allocate(template, requests)).thenReturn(List.of("101:1", "UNKNOWN"));
        when(grants.grant(1, "one", "101:1")).thenReturn(grant);
        var keys = List.of(grant.identity(), new RequestKey(2, "two"));
        when(rows.lookup(template, keys)).thenThrow(new TransactionSystemException("primary offline"));
        var wallet = new RedisCouponWallet(mock(), grants, rows, signals, meters);
        var replies = wallet.accept(template, requests);
        assertEquals(CouponClaimReceipt.of(101, false), replies.get(0).result().walletReceipt());
        assertEquals(CouponClaimReceipt.unknown(), replies.get(1).result().walletReceipt());
        verify(rows).lookup(template, keys);
        verifyNoMoreInteractions(rows);
    }

    @Test
    void kafkaQueuesOriginalGrantsOnlyAndBatchesDeliveryWithoutLedgerOrWalletReads() {
        KafkaTemplate<String, Object> producer = mock();
        ObjectProvider<RedisCouponWallet> provider = mock();
        var templates = mock(com.mall.coupon.mapper.CouponTemplateMapper.class);
        template.setRedisIssueEpoch("epoch");
        template.setStatus(com.mall.coupon.domain.enums.CouponEnums.TEMPLATE_ACTIVE);
        when(templates.findReadOnly(51)).thenReturn(template);
        var wallet = new RedisCouponWallet(templates, grants, rows, signals, meters);
        var notifier = new CouponDeliverySignals(meters, 2, Long.MAX_VALUE, 0, () -> 1L);
        when(signals.getIfAvailable()).thenReturn(notifier);
        when(provider.getObject()).thenReturn(wallet);
        var kafka = new RedisWalletKafka(producer, provider, meters, mock());
        wallet.configureKafka(kafka);
        var requests = List.of(new Request(1, "a", "x"), new Request(1, "a", "y"), new Request(2, "b", "z"));
        var a = live(1, "a", 101);
        var b = live(2, "b", 102);
        var taskA = new RedisWalletTask(51, 1, "a", 101);
        var taskB = new RedisWalletTask(51, 2, "b", 102);
        var broker = new CompletableFuture<SendResult<String, Object>>();
        when(producer.send(RedisWalletKafka.TOPIC, "1", taskA)).thenReturn(broker);
        when(producer.send(RedisWalletKafka.TOPIC, "2", taskB)).thenReturn(broker);
        when(grants.allocate(template, requests)).thenReturn(List.of("NEW:101:1", "101:1", "NEW:102:1"));
        when(grants.grant(1, "a", "101:1")).thenReturn(a);
        when(grants.grant(2, "b", "102:1")).thenReturn(b);
        var replies = wallet.accept(template, requests);
        assertEquals(CouponClaimReceipt.of(101, false), replies.get(0).result().walletReceipt());
        assertEquals(CouponClaimReceipt.of(101, false), replies.get(1).result().walletReceipt());
        verify(producer).send(RedisWalletKafka.TOPIC, "1", taskA);
        verify(producer).send(RedisWalletKafka.TOPIC, "2", taskB);
        verifyNoMoreInteractions(rows, producer);
        broker.complete(null);
        var tasks = List.of(taskA, taskB, taskA);
        when(grants.outstanding(template, tasks)).thenReturn(List.of(a, b, a)).thenReturn(List.of());
        when(grants.lookup(template, 1, "a")).thenReturn("101:1");
        var delivered = CouponClaimReceipt.of(101, true);
        var waiter = notifier.awaitSince(51, 1, replies.get(0).result().walletReceipt(), 0L).toCompletableFuture();
        try {
            doAnswer(ack -> {
                assertEquals(delivered, waiter.getNow(null));
                assertEquals(delivered, wallet.lookup(template, 1, "a"));
                throw new IllegalStateException("acknowledgement reply lost");
            }).when(grants).acknowledge(template, List.of(a, b));
            kafka.onTasks(tasks);
        } finally {
            waiter.cancel(false);
        }
        kafka.onTasks(tasks);
        var order = org.mockito.Mockito.inOrder(rows, grants);
        order.verify(rows).persist(template, List.of(a, b));
        order.verify(grants).acknowledge(template, List.of(a, b));
        verifyNoMoreInteractions(rows);
        assertEquals(2, metric("kafka_sent"));
        assertEquals(2, meters.get("mall.coupon.redis.wallet.stage").tag("phase", "kafka_ack").timer().count());
        assertEquals(6, metric("kafka_fetched"));
        assertEquals(4, metric("kafka_replayed_or_stale"));
        assertEquals(1, metric("ack_unconfirmed"));
        verify(templates).findReadOnly(51);
        verify(grants).lookup(template, 1, "a");
        when(grants.lookup(template, 1, "other")).thenReturn("101:1");
        when(grants.grant(1, "other", "101:1")).thenReturn(live(1, "other", 101));
        assertEquals(CouponClaimReceipt.of(101, false), wallet.lookup(template, 1, "other"));
        verify(rows).lookup(template, 1, "other");
        when(grants.lookup(template, 2, "a")).thenReturn("101:1");
        when(grants.grant(2, "a", "101:1")).thenReturn(live(2, "a", 101));
        assertEquals(CouponClaimReceipt.of(101, false), wallet.lookup(template, 2, "a"));
        verify(rows).lookup(template, 2, "a");
    }

    @Test
    void cacheOnlyActiveTrialTemplatesAndKeepClosedGrantsOnTheirOriginalPath() {
        var templates = mock(com.mall.coupon.mapper.CouponTemplateMapper.class);
        var wallet = new RedisCouponWallet(templates, grants, rows, signals, meters);
        when(templates.findReadOnly(51)).thenReturn(template);
        assertNull(wallet.forClaim(51));
        template.setRedisIssueEpoch("e");
        template.setStatus(com.mall.coupon.domain.enums.CouponEnums.TEMPLATE_DRAFT);
        assertEquals(template, wallet.forClaim(51));
        template.setStatus(com.mall.coupon.domain.enums.CouponEnums.TEMPLATE_ACTIVE);
        assertEquals(template, wallet.forClaim(51));
        assertEquals(template, wallet.forClaim(51));
        verify(templates, times(3)).findReadOnly(51);
        wallet.close(template);
        template.setStatus(com.mall.coupon.domain.enums.CouponEnums.TEMPLATE_ENDED);
        assertEquals(template, wallet.forClaim(51));
        verify(templates, times(4)).findReadOnly(51);
    }

    @Test
    void hotActiveHintUsesOnlyCachedActiveRedisTemplateWithoutExtraReads() {
        var templates = mock(com.mall.coupon.mapper.CouponTemplateMapper.class);
        var wallet = new RedisCouponWallet(templates, grants, rows, signals, meters);
        when(templates.findReadOnly(51)).thenReturn(template);
        assertFalse(wallet.isHotActive(51));
        verifyNoInteractions(templates, grants, rows);
        assertNull(wallet.forClaim(51));
        assertFalse(wallet.isHotActive(51));
        template.setRedisIssueEpoch("e");
        template.setStatus(com.mall.coupon.domain.enums.CouponEnums.TEMPLATE_DRAFT);
        assertEquals(template, wallet.forClaim(51));
        assertFalse(wallet.isHotActive(51));
        template.setStatus(com.mall.coupon.domain.enums.CouponEnums.TEMPLATE_ACTIVE);
        assertEquals(template, wallet.forClaim(51));
        assertTrue(wallet.isHotActive(51));
        assertTrue(wallet.isHotActive(51));
        verify(templates, times(3)).findReadOnly(51);
        verifyNoInteractions(grants, rows);
        wallet.close(template);
        assertFalse(wallet.isHotActive(51));
        verify(templates, times(3)).findReadOnly(51);
    }

    @Test
    void kafkaUnavailableRetainsOriginalGrantAndRetryDoesNotBypassQueue() {
        KafkaTemplate<String, Object> producer = mock();
        var kafka = new RedisWalletKafka(producer, mock(), meters, mock());
        var wallet = new RedisCouponWallet(mock(), grants, rows, signals, meters);
        wallet.configureKafka(kafka);
        var a = live(1, "a", 101);
        var task = new RedisWalletTask(51, 1, "a", 101);
        var requests = List.of(new Request(1, "a", "x"));
        when(producer.send(RedisWalletKafka.TOPIC, "1", task)).thenThrow(new IllegalStateException())
                .thenReturn(CompletableFuture.failedFuture(new IllegalStateException()));
        when(grants.allocate(template, requests)).thenReturn(List.of("NEW:101:1")).thenReturn(List.of("101:1"));
        when(grants.grant(1, "a", "101:1")).thenReturn(a);
        for (int attempt = 0; attempt < 2; attempt++) {
            assertEquals(CouponClaimReceipt.of(101, false), wallet.accept(template, requests).get(0).result().walletReceipt());
        }
        verify(producer).send(RedisWalletKafka.TOPIC, "1", task);
        verify(rows).lookup(template, List.of(a.identity()));
        verifyNoMoreInteractions(rows);
        kafka.publish(template, List.of(a));
        assertEquals(2, metric("kafka_deferred"));
        verify(grants, never()).acknowledge(any(), anyList());
    }

    @Test
    void walletListenerFetchSettingsKeepTheOriginalBatchAndRecoveryBounds() throws NoSuchMethodException {
        var listener = RedisWalletKafka.class.getMethod("onTasks", List.class).getAnnotation(KafkaListener.class);
        var defaults = new MockEnvironment();
        var interactive = new MockEnvironment()
                .withProperty("mall.coupon.redis-wallet.fetch-min-bytes", "1")
                .withProperty("mall.coupon.redis-wallet.fetch-max-wait-ms", "500");
        var properties = List.of(listener.properties());
        assertEquals(List.of("max.poll.records=256", "fetch.min.bytes=4096", "fetch.max.wait.ms=8",
                "session.timeout.ms=12000", "heartbeat.interval.ms=3000"),
                properties.stream().map(defaults::resolveRequiredPlaceholders).toList());
        assertEquals(List.of("max.poll.records=256", "fetch.min.bytes=1", "fetch.max.wait.ms=500",
                "session.timeout.ms=12000", "heartbeat.interval.ms=3000"),
                properties.stream().map(interactive::resolveRequiredPlaceholders).toList());
    }

    @Test
    void oneRecordAndBatchedPollsReuseOriginalGrantsAfterAnInterleavedRedelivery() {
        ObjectProvider<RedisCouponWallet> provider = mock();
        var templates = mock(com.mall.coupon.mapper.CouponTemplateMapper.class);
        template.setRedisIssueEpoch("epoch");
        template.setStatus(com.mall.coupon.domain.enums.CouponEnums.TEMPLATE_ACTIVE);
        when(templates.findReadOnly(51)).thenReturn(template);
        var wallet = new RedisCouponWallet(templates, grants, rows, signals, meters);
        when(provider.getObject()).thenReturn(wallet);
        var kafka = new RedisWalletKafka(mock(), provider, meters, mock());
        wallet.configureKafka(kafka);
        var a = new RedisWalletTask(51, 1, "a", 101);
        var b = new RedisWalletTask(51, 2, "b", 102);
        var original = live(1, "a", 101);
        var next = live(2, "b", 102);
        when(grants.outstanding(template, List.of(a))).thenReturn(List.of(original));
        when(grants.outstanding(template, List.of(a, b))).thenReturn(List.of(next));
        kafka.onTasks(List.of(a));
        kafka.onTasks(List.of(a, b));
        var delivery = org.mockito.Mockito.inOrder(rows, grants);
        delivery.verify(rows).persist(template, List.of(original));
        delivery.verify(grants).acknowledge(template, List.of(original));
        delivery.verify(rows).persist(template, List.of(next));
        delivery.verify(grants).acknowledge(template, List.of(next));
        verifyNoMoreInteractions(rows);
        assertEquals(1, metric("kafka_replayed_or_stale"));
        verify(grants, never()).allocate(any(), anyList());
    }

    @Test
    void kafkaCannotMintFromAnUnknownTemplateOrAnUnmatchedGrant() {
        ObjectProvider<RedisCouponWallet> provider = mock();
        var wallet = mock(RedisCouponWallet.class);
        when(provider.getObject()).thenReturn(wallet);
        var kafka = new RedisWalletKafka(mock(), provider, meters, mock());
        var valid = new RedisWalletTask(51, 1, "a", 101);
        when(wallet.forClaim(51)).thenReturn(template);
        kafka.onTasks(List.of(new RedisWalletTask(99, 2, "b", 102), new RedisWalletTask(51, 1, "", 103), valid));
        verify(wallet).consume(template, List.of(valid));
        assertEquals(2, metric("kafka_invalid"));
        var topic = RedisWalletKafka.redisWalletTopic(8, 3);
        assertEquals(8, topic.numPartitions());
        assertEquals(3, topic.replicationFactor());
    }

    @Test
    void redriveLeavesDeadlinesUntouchedUntilGrantPartitionsAreAssigned() {
        KafkaListenerEndpointRegistry registry = mock();
        MessageListenerContainer listener = mock();
        var kafka = new RedisWalletKafka(mock(), mock(), meters, registry);
        var wallet = new RedisCouponWallet(mock(), grants, rows, signals, meters);
        wallet.configureKafka(kafka);
        wallet.recover();
        when(registry.getListenerContainer(RedisWalletKafka.LISTENER)).thenReturn(listener);
        wallet.recover();
        when(listener.isRunning()).thenReturn(true);
        wallet.recover();
        when(listener.getAssignedPartitions()).thenReturn(List.of(new TopicPartition(RedisWalletKafka.TOPIC, 0)));
        when(listener.isPauseRequested()).thenReturn(true);
        wallet.recover();
        verify(grants, never()).dueTemplates();
        when(listener.isPauseRequested()).thenReturn(false);
        wallet.recover();
        verify(grants).dueTemplates();
    }

    @Test
    void commitTraceIncludesOnlyTheSuccessfulBatchAndNoRetryOrFailedWrite(@TempDir Path directory) throws Exception {
        var wallet = new RedisCouponWallet(mock(), grants, rows, signals, meters);
        var first = live(1, "first", 101);
        var second = live(2, "second", 102);
        var requests = List.of(new Request(1, "first", "a"), new Request(2, "second", "b"));
        when(grants.allocate(template, requests)).thenReturn(List.of("NEW:101:1", "NEW:102:1"));
        when(grants.grant(1, "first", "101:1")).thenReturn(first);
        when(grants.grant(2, "second", "102:1")).thenReturn(second);
        var failed = List.of(new Request(3, "lost", "c"));
        var third = live(3, "lost", 103);
        when(grants.allocate(template, failed)).thenReturn(List.of("NEW:103:1"));
        when(grants.grant(3, "lost", "103:1")).thenReturn(third);
        doThrow(new TransactionSystemException("uncertain")).when(rows).persist(template, List.of(third));
        when(rows.inspect(template, List.of(third))).thenThrow(new IllegalStateException("unavailable"));
        var replay = List.of(requests.get(0));
        when(grants.allocate(template, replay)).thenReturn(List.of("101:1"));
        when(rows.lookup(template, List.of(first.identity()))).thenReturn(Map.of(first.identity(), new WalletRow(101L, 9L)));
        var path = directory.resolve("wallet.jfr");
        try (var recording = new Recording()) {
            recording.enable("mall.WalletCommitted");
            recording.start();
            wallet.accept(template, requests);
            wallet.accept(template, failed);
            wallet.accept(template, replay);
            recording.stop();
            recording.dump(path);
        }
        var marks = RecordingFile.readAllEvents(path).stream()
                .filter(event -> event.getEventType().getName().equals("mall.WalletCommitted")).toList();
        assertEquals(List.of(101L, 102L), marks.stream().map(event -> event.getLong("claim")).sorted().toList());
        assertEquals(51L, marks.get(0).getLong("template"));
        assertEquals(marks.get(0).getLong("epochMillis"), marks.get(1).getLong("epochMillis"));
    }

    @Test
    void walletKafkaListenerDeclaresDedicatedConcurrencyOverride() throws NoSuchMethodException {
        var listener = RedisWalletKafka.class.getMethod("onTasks", List.class)
                .getAnnotation(KafkaListener.class);
        assertNotNull(listener);
        assertEquals("${mall.coupon.redis-wallet.concurrency:${spring.kafka.listener.concurrency:2}}",
                listener.concurrency());
    }

    private double metric(String operation) {
        return meters.get("mall.coupon.redis.wallet").tag("operation", operation).counter().count();
    }

    private static Grant live(long buyer, String key, long id) {
        return new Grant(buyer, key, id, LocalDateTime.now().minusMinutes(1));
    }
}
