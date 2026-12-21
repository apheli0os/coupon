package com.mall.seckill.service.impl;

import com.mall.common.ResultCode;
import com.mall.common.constants.CommonConstant;
import com.mall.common.constants.RedisKey;
import com.mall.common.context.UserContext;
import com.mall.common.exception.AdmissionBackpressureException;
import com.mall.common.exception.BizException;
import com.mall.common.message.SeckillOrderMessage;
import com.mall.common.metrics.BusinessMetrics;
import com.mall.common.seckill.SeckillReservationStore;
import com.mall.common.seckill.SeckillReservationStore.RequestReceipt;
import com.mall.common.util.IdGenerator;
import com.mall.seckill.config.SeckillAdmissionProperties;
import com.mall.seckill.config.SeckillAdmissionProperties.Mode;
import com.mall.seckill.domain.entity.SeckillActivity;
import com.mall.seckill.domain.vo.SeckillReceipt;
import com.mall.seckill.service.AdmissionBacklog;
import com.mall.seckill.service.AdmissionInventory;
import com.mall.seckill.service.SeckillActivityService;
import com.mall.seckill.service.SeckillSoldOutGate;
import com.mall.seckill.service.SkuSales;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.data.redis.RedisConnectionFailureException;
import org.springframework.data.redis.RedisSystemException;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.nullable;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class ShardedSeckillTest {

    private static final long ACTIVITY = 2001L;
    private static final long USER = 1001L;
    private static final String REQUEST = "client-key";
    private static final String ORDER = "candidate";
    private static final String SKU = "sku-135";

    private final SeckillActivityService activities = mock();
    private final SeckillReservationStore reservations = mock();
    private final AdmissionInventory admissions = mock();
    private final IdGenerator ids = mock();
    private final BusinessMetrics metrics = mock();
    private final SeckillSoldOutGate gate = mock();
    private final SkuSales skus = mock();
    private final KafkaTemplate<String, Object> kafka = mock();
    private final AdmissionBacklog backlog = mock();
    private final CompletableFuture<SendResult<String, Object>> send = new CompletableFuture<>();
    private final SeckillServiceImpl service = new SeckillServiceImpl(activities, reservations, admissions, ids,
            mock(), metrics, new SeckillAdmissionProperties(Mode.REDIS_SHARDED), gate, skus, kafka, backlog);
    private final SeckillActivity activity = new SeckillActivity();

    @BeforeEach
    void setUp() {
        UserContext.set(USER);
        activity.setId(ACTIVITY);
        activity.setStatus(1);
        activity.setProductCode(SKU);
        activity.setProductName("Product");
        activity.setSeckillPrice(new BigDecimal("22.10"));
        activity.setStartTime(LocalDateTime.now().minusMinutes(10));
        activity.setEndTime(LocalDateTime.now().plusMinutes(10));
        when(activities.getDetail(ACTIVITY)).thenReturn(activity);
        when(ids.nextIdStr()).thenReturn(ORDER);
        when(skus.merchantId(SKU)).thenReturn(19L);
    }

    @AfterEach
    void clearUser() {
        UserContext.clear();
    }

    @Test
    void drainRejectsUnknownAndUnkeyedRequestsBeforeAnyReservationOrIdAllocation() {
        when(backlog.draining()).thenReturn(true);
        when(gate.isSoldOut(ACTIVITY)).thenReturn(true);

        assertCode(ResultCode.PARAM_ERROR, "invalid key");
        assertEquals(ResultCode.SECKILL_SYSTEM_BUSY.getCode(),
                assertThrows(AdmissionBackpressureException.class, () -> service.seckill(ACTIVITY)).getCode());
        verifyNoInteractions(reservations, admissions);
        assertCode(ResultCode.SECKILL_SYSTEM_BUSY, REQUEST);

        verify(reservations).findRequestReceipt(ACTIVITY, USER, REQUEST);
        verify(admissions).receipt(ACTIVITY, USER, REQUEST);
        verify(admissions).archivedReceipt(ACTIVITY, USER, REQUEST);
        verify(reservations, never()).reserve(any(), any(), any());
        verify(backlog, times(2)).recordRejection();
        verify(metrics, times(2)).recordRejected();
        verifyNoInteractions(activities, ids, gate, skus, kafka);
    }

    @Test
    void drainPreservesRedisFirstReplayAndArchivedReceiptTypes() {
        when(backlog.draining()).thenReturn(true);
        when(reservations.findRequestReceipt(ACTIVITY, USER, REQUEST)).thenReturn("legacy");
        when(admissions.receipt(ACTIVITY, USER, "sql")).thenReturn("durable");
        when(admissions.archivedReceipt(ACTIVITY, USER, "old")).thenReturn("archived");

        assertEquals(new SeckillReceipt("legacy", SeckillReceipt.State.PROVISIONAL), service.purchase(ACTIVITY, REQUEST));
        verifyNoInteractions(admissions);
        assertEquals(new SeckillReceipt("durable", SeckillReceipt.State.DURABLY_ACCEPTED), service.purchase(ACTIVITY, "sql"));
        assertEquals(new SeckillReceipt("archived", SeckillReceipt.State.PROVISIONAL), service.purchase(ACTIVITY, "old"));

        verify(backlog, never()).recordRejection();
        verify(reservations, never()).reserve(any(), any(), any());
        verifyNoInteractions(activities, ids, gate, skus, kafka, metrics);
    }

    @Test
    void drainRecoversReceiptsDuringRedisOutageAndDoesNotCountAnUnknownResultAsARejection() {
        when(backlog.draining()).thenReturn(true);
        var unavailable = new RedisConnectionFailureException("Redis offline");
        when(reservations.findRequestReceipt(eq(ACTIVITY), eq(USER), any())).thenThrow(unavailable);
        when(admissions.receipt(ACTIVITY, USER, "sql")).thenReturn("durable");
        when(admissions.archivedReceipt(ACTIVITY, USER, "old")).thenReturn("archived");

        assertEquals(new SeckillReceipt("durable", SeckillReceipt.State.DURABLY_ACCEPTED), service.purchase(ACTIVITY, "sql"));
        assertEquals(new SeckillReceipt("archived", SeckillReceipt.State.PROVISIONAL), service.purchase(ACTIVITY, "old"));
        assertSame(unavailable, assertThrows(RedisConnectionFailureException.class, () -> service.purchase(ACTIVITY, REQUEST)));

        verify(backlog, never()).recordRejection();
        verify(reservations, never()).reserve(any(), any(), any());
        verifyNoInteractions(activities, ids, gate, skus, kafka, metrics);
    }

    @Test
    void acceptsWithOneReservationAndReturnsBeforeKafkaAcknowledges() {
        when(reservations.reserve(any(), eq(REQUEST), any())).thenAnswer(invocation -> {
            SeckillOrderMessage message = invocation.getArgument(0);
            assertEquals(0, message.getStockBucket());
            assertTrue(invocation.<Duration>getArgument(2).compareTo(Duration.ofSeconds(1)) >= 0);
            return new long[]{0, 7};
        });
        when(kafka.send(eq(CommonConstant.MQ_TOPIC_SECKILL), eq(Long.toString(USER)), any())).thenAnswer(invocation -> {
            SeckillOrderMessage message = invocation.getArgument(2);
            assertEquals(ORDER, message.getOrderId());
            assertEquals(USER, message.getUserId());
            assertEquals(ACTIVITY, message.getActivityId());
            assertEquals(7, message.getStockBucket());
            assertEquals(SKU, message.getProductCode());
            assertEquals(19L, message.getMerchantId());
            assertEquals(activity.getProductName(), message.getProductName());
            assertEquals(activity.getSeckillPrice(), message.getSeckillPrice());
            assertEquals(1, message.getQuantity());
            assertTrue(message.getReservationTracked());
            assertFalse(message.getDurableAdmission());
            assertTrue(message.getProducerSendMillis() > 0);
            return send;
        });

        assertEquals(new SeckillReceipt(ORDER, SeckillReceipt.State.PROVISIONAL), service.purchase(ACTIVITY, REQUEST));
        assertFalse(send.isDone());
        send.complete(null);
        verify(reservations, never()).confirmClaimOrRelease(ACTIVITY, ORDER);
        verify(reservations, never()).findRequestReceipt(ACTIVITY, USER, REQUEST);
        verifyNoInteractions(admissions);
        verify(metrics).recordSuccess();
        verify(metrics).recordLatency(any());
    }

    @Test
    void reservedKeyReplaysItsReceiptAndMissingReceiptIsBusy() {
        reserve(1, -1);
        when(reservations.findRequestReceipt(ACTIVITY, USER, REQUEST)).thenReturn("original").thenReturn(null);

        assertEquals("original", service.seckill(ACTIVITY, REQUEST));
        assertCode(ResultCode.SECKILL_SYSTEM_BUSY, REQUEST);
        verifyNoInteractions(admissions, kafka);
    }

    @Test
    void soldOutCacheChecksKeyedReceiptsAndBypassesAllDependenciesForUnkeyedCalls() {
        when(gate.isSoldOut(ACTIVITY)).thenReturn(true);
        assertEquals(ResultCode.SECKILL_SOLD_OUT.getCode(),
                assertThrows(BizException.class, () -> service.seckill(ACTIVITY)).getCode());
        verifyNoInteractions(activities, reservations, admissions, ids, skus, kafka);

        when(reservations.findRequestReceiptWithStatus(ACTIVITY, USER, REQUEST))
                .thenReturn(new RequestReceipt("original", RedisKey.STATUS_ACTIVE), new RequestReceipt(null, RedisKey.STATUS_ACTIVE));
        assertEquals("original", service.seckill(ACTIVITY, REQUEST));
        assertCode(ResultCode.SECKILL_SOLD_OUT, REQUEST);
        assertCode(ResultCode.PARAM_ERROR, "invalid key");
        verifyNoInteractions(activities, admissions, ids, skus, kafka);
    }

    @Test
    void receiptLookupPrefersRedisAndCanReadAnOlderDurableReceipt() {
        when(reservations.findRequestReceipt(ACTIVITY, USER, REQUEST)).thenReturn("redis").thenReturn(null);
        when(admissions.receipt(ACTIVITY, USER, REQUEST)).thenReturn("durable");

        assertEquals("redis", service.findReceipt(ACTIVITY, REQUEST));
        verifyNoInteractions(admissions);
        assertEquals("durable", service.findReceipt(ACTIVITY, REQUEST));
    }

    @Test
    void soldOutGateCanReplayAnOriginalDurableReceiptAfterCutover() {
        when(gate.isSoldOut(ACTIVITY)).thenReturn(true);
        when(reservations.findRequestReceiptWithStatus(ACTIVITY, USER, REQUEST)).thenReturn(new RequestReceipt(null, "D:3:1"));
        when(admissions.receipt(ACTIVITY, USER, REQUEST)).thenReturn("durable");
        assertEquals(new SeckillReceipt("durable", SeckillReceipt.State.DURABLY_ACCEPTED), service.purchase(ACTIVITY, REQUEST));
        verifyNoInteractions(activities, ids, skus, kafka);
    }

    @Test
    void durableRedisStatusCanOnlyReplaySqlAndCannotDispatchAnotherOrder() {
        reserve(-5, -1);
        when(admissions.receipt(ACTIVITY, USER, REQUEST)).thenReturn("durable", (String) null);
        assertEquals(new SeckillReceipt("durable", SeckillReceipt.State.DURABLY_ACCEPTED), service.purchase(ACTIVITY, REQUEST));
        assertCode(ResultCode.SECKILL_SYSTEM_BUSY, REQUEST);
        verifyNoInteractions(kafka);
    }

    @Test
    void redisReadOrReserveFailureCanRecoverFromSqlWithoutSubmittingAgain() {
        var unavailable = new RedisConnectionFailureException("Redis offline");
        when(admissions.receipt(ACTIVITY, USER, REQUEST)).thenReturn("durable", "durable", null);
        when(reservations.findRequestReceipt(ACTIVITY, USER, REQUEST)).thenThrow(unavailable);
        when(reservations.reserve(any(), eq(REQUEST), any())).thenThrow(unavailable);

        var expected = new SeckillReceipt("durable", SeckillReceipt.State.DURABLY_ACCEPTED);
        assertEquals(expected, service.lookupReceipt(ACTIVITY, REQUEST));
        assertEquals(expected, service.purchase(ACTIVITY, REQUEST));
        assertSame(unavailable, assertThrows(RedisConnectionFailureException.class,
                () -> service.purchase(ACTIVITY, REQUEST)));
        verifyNoInteractions(kafka);
    }

    @Test
    void cacheRedisFailureCanReplayButSqlActivityFailureDoesNotTryAnotherSqlOperation() {
        var unavailable = new DataAccessResourceFailureException("SQL offline");
        when(activities.getDetail(ACTIVITY)).thenThrow(new RedisSystemException("Redis cache offline", null))
                .thenThrow(unavailable);
        when(admissions.receipt(ACTIVITY, USER, REQUEST)).thenReturn("durable");
        assertEquals("durable", service.seckill(ACTIVITY, REQUEST));
        assertSame(unavailable, assertThrows(DataAccessResourceFailureException.class,
                () -> service.purchase(ACTIVITY, REQUEST)));
        verify(admissions).receipt(ACTIVITY, USER, REQUEST);
        verifyNoInteractions(kafka);
    }

    @Test
    void aRedisActivationCannotAdmitWhileTheDatabaseStillShowsADraft() {
        activity.setStatus(0);
        assertCode(ResultCode.SECKILL_NOT_STARTED, REQUEST);
        verify(reservations).findRequestReceipt(ACTIVITY, USER, REQUEST);
        verify(reservations, never()).reserve(any(), any(), any());
        verifyNoInteractions(admissions, ids, skus, kafka);
    }

    @Test
    void keyedReceiptStaysReplayableAfterTheActivityEnds() {
        activity.setEndTime(LocalDateTime.now().minusMinutes(1));
        when(reservations.findRequestReceipt(ACTIVITY, USER, REQUEST)).thenReturn("original").thenReturn(null);
        assertEquals("original", service.seckill(ACTIVITY, REQUEST));
        assertCode(ResultCode.SECKILL_ENDED, REQUEST);
        verify(admissions).receipt(ACTIVITY, USER, REQUEST);
        verifyNoInteractions(ids, skus, kafka);
    }

    @ParameterizedTest
    @CsvSource({"-1,SECKILL_NOT_STARTED", "-2,SECKILL_DUPLICATE", "-3,SECKILL_SOLD_OUT",
                "-4,SECKILL_SYSTEM_BUSY", "4294967296,SECKILL_SYSTEM_BUSY"})
    void rejectionCodesDoNotSendAndOnlySoldOutInstallsAGate(long code, ResultCode result) {
        reserve(code, -1);
        assertCode(result, REQUEST);
        if (code == -1 || code == -4) {
            verify(admissions).receipt(ACTIVITY, USER, REQUEST);
        } else {
            verifyNoInteractions(admissions);
        }
        verifyNoInteractions(kafka);
        if (result == ResultCode.SECKILL_SOLD_OUT) {
            verify(gate).markSoldOut(ACTIVITY);
            verify(metrics).recordSoldOut();
        } else {
            verify(gate, never()).markSoldOut(ACTIVITY);
            verify(metrics).recordRejected();
        }
    }

    @Test
    void lateNegativeAckClearsTheGateWhenTheReservationIsUnconfirmed() {
        reserve(0, 1);
        when(kafka.send(eq(CommonConstant.MQ_TOPIC_SECKILL), eq(Long.toString(USER)), any())).thenReturn(send);
        assertEquals(ORDER, service.seckill(ACTIVITY, REQUEST));
        send.completeExceptionally(new IllegalStateException("Kafka timeout"));
        verify(reservations).confirmClaimOrRelease(ACTIVITY, ORDER);
        verify(gate).clear(ACTIVITY);
    }

    @Test
    void alreadyFailedFutureReportsFailureBeforeAcceptingTheReceipt() {
        reserve(0, 1);
        send.completeExceptionally(new IllegalStateException("Producer unavailable"));
        when(kafka.send(eq(CommonConstant.MQ_TOPIC_SECKILL), eq(Long.toString(USER)), any())).thenReturn(send);

        assertCode(ResultCode.MQ_SEND_FAILED, REQUEST);
        verify(reservations).confirmClaimOrRelease(ACTIVITY, ORDER);
        verify(gate).clear(ACTIVITY);
        verify(metrics, never()).recordSuccess();
    }

    @Test
    void synchronousSendFailureReturnsAClaimedReceiptAndOtherwiseReportsFailure() {
        reserve(0, 1);
        when(kafka.send(eq(CommonConstant.MQ_TOPIC_SECKILL), eq(Long.toString(USER)), any()))
                .thenThrow(new IllegalStateException("Producer unavailable"));
        when(reservations.confirmClaimOrRelease(ACTIVITY, ORDER)).thenReturn(true, false);

        assertEquals(ORDER, service.seckill(ACTIVITY, REQUEST));
        verify(gate, never()).clear(ACTIVITY);
        assertCode(ResultCode.MQ_SEND_FAILED, REQUEST);
        verify(gate).clear(ACTIVITY);
    }

    @Test
    void recoveryCanResolveADispatchFailureWhenRedisIsTemporarilyUnavailable() {
        reserve(0, 1);
        when(kafka.send(eq(CommonConstant.MQ_TOPIC_SECKILL), eq(Long.toString(USER)), any()))
                .thenThrow(new IllegalStateException("Producer unavailable"));
        when(reservations.confirmClaimOrRelease(ACTIVITY, ORDER)).thenThrow(new IllegalStateException("Redis offline"));

        assertCode(ResultCode.MQ_SEND_FAILED, REQUEST);
        verify(gate, never()).clear(ACTIVITY);
    }

    private void reserve(long code, long bucket) {
        when(reservations.reserve(any(), nullable(String.class), any())).thenReturn(new long[]{code, bucket});
    }

    private void assertCode(ResultCode result, String key) {
        assertEquals(result.getCode(), assertThrows(BizException.class, () -> service.seckill(ACTIVITY, key)).getCode());
    }
}
