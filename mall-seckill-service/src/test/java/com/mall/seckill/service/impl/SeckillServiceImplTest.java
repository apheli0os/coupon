package com.mall.seckill.service.impl;

import com.mall.common.R;
import com.mall.common.ResultCode;
import com.mall.common.context.UserContext;
import com.mall.common.exception.BizException;
import com.mall.common.message.OrderQueryResult;
import com.mall.common.message.SeckillOrderMessage;
import com.mall.common.metrics.BusinessMetrics;
import com.mall.common.seckill.SeckillReservationStore;
import com.mall.common.seckill.ReleaseReason;
import com.mall.common.util.IdGenerator;
import com.mall.seckill.config.SeckillAdmissionProperties;
import com.mall.seckill.config.SeckillAdmissionProperties.Mode;
import com.mall.seckill.domain.entity.SeckillActivity;
import com.mall.seckill.domain.vo.SeckillReceipt;
import com.mall.seckill.feign.OrderFeignClient;
import com.mall.seckill.feign.fallback.OrderFeignClientFallbackFactory;
import com.mall.seckill.service.SeckillActivityService;
import com.mall.seckill.service.AdmissionInventory;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.dao.DataAccessResourceFailureException;

import java.math.BigDecimal;
import java.time.LocalDateTime;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class SeckillServiceImplTest {

    private SeckillActivityService activityService;
    private SeckillReservationStore reservations;
    private AdmissionInventory admissions;
    private IdGenerator idGenerator;
    private OrderFeignClient orderFeignClient;
    private BusinessMetrics metrics;
    private SeckillServiceImpl seckillService;

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setUp() {
        activityService = mock(SeckillActivityService.class);
        reservations = mock(SeckillReservationStore.class);
        admissions = mock(AdmissionInventory.class);
        idGenerator = mock(IdGenerator.class);
        orderFeignClient = mock(OrderFeignClient.class);
        metrics = mock(BusinessMetrics.class);
        seckillService = new SeckillServiceImpl(
                activityService, reservations, admissions,
                idGenerator, orderFeignClient, metrics, new SeckillAdmissionProperties(Mode.SQL_DURABLE),
                mock(), mock(), mock());
        UserContext.set(1001L);
    }

    @AfterEach
    void tearDown() {
        UserContext.clear();
    }

    @Test
    void retriesReturnTheOriginalReceiptWithoutOpeningTheActivityOrPublishingAgain() {
        when(admissions.receipt(2001L, 1001L, "client-123")).thenReturn("9007199254740993");

        assertEquals("9007199254740993", seckillService.seckill(2001L, "client-123"));
        verifyNoInteractions(activityService, idGenerator, reservations);
    }

    @Test
    void existingLegacyReceiptRemainsReadable() {
        when(reservations.findRequestReceipt(2001L, 1001L, "old")).thenReturn("old-order");
        assertEquals("old-order", seckillService.seckill(2001L, "old"));
        verifyNoInteractions(activityService, idGenerator);
    }

    @Test
    void purchasePropagatesASqlReceiptFailureAfterExactlyOneLookup() {
        var unavailable = new DataAccessResourceFailureException("SQL offline");
        when(admissions.receipt(2001L, 1001L, "key")).thenThrow(unavailable);
        assertSame(unavailable, assertThrows(DataAccessResourceFailureException.class,
                () -> seckillService.purchase(2001L, "key")));
        verify(admissions).receipt(2001L, 1001L, "key");
        verifyNoMoreInteractions(admissions);
        verifyNoInteractions(reservations, activityService, idGenerator);
    }

    @Test
    void lookupPropagatesASqlReceiptFailureAfterExactlyOneLookup() {
        var unavailable = new DataAccessResourceFailureException("SQL offline");
        when(admissions.receipt(2001L, 1001L, "key")).thenThrow(unavailable);
        assertSame(unavailable, assertThrows(DataAccessResourceFailureException.class,
                () -> seckillService.lookupReceipt(2001L, "key")));
        verify(admissions).receipt(2001L, 1001L, "key");
        verify(reservations).findRequestReceipt(2001L, 1001L, "key");
        verifyNoMoreInteractions(admissions, reservations);
    }

    @Test
    void readOnlyLookupCanRecoverAnExistingProvisionalReceiptDuringSqlFailover() {
        when(admissions.receipt(2001L, 1001L, "key")).thenThrow(new DataAccessResourceFailureException("SQL offline"));
        when(reservations.findRequestReceipt(2001L, 1001L, "key")).thenReturn("legacy");
        assertEquals(new SeckillReceipt("legacy", SeckillReceipt.State.PROVISIONAL),
                seckillService.lookupReceipt(2001L, "key"));
        verify(admissions).receipt(2001L, 1001L, "key");
        verifyNoMoreInteractions(admissions);
    }

    @Test
    void aMissingSqlReceiptChecksLegacyRedisOnceAndReturnsNoReceipt() {
        assertNull(seckillService.lookupReceipt(2001L, "key"));
        verify(admissions).receipt(2001L, 1001L, "key");
        verify(reservations).findRequestReceipt(2001L, 1001L, "key");
        verifyNoMoreInteractions(admissions, reservations);
    }

    @Test
    void durableWriteFailureDoesNotRepeatTheInitialSqlReceiptLookup() {
        var unavailable = new DataAccessResourceFailureException("SQL offline during write");
        when(activityService.getDetail(2001L)).thenReturn(activeActivity(2001L));
        when(idGenerator.nextIdStr()).thenReturn("candidate");
        when(admissions.accept(any(), eq("key"))).thenThrow(unavailable);
        assertSame(unavailable, assertThrows(DataAccessResourceFailureException.class,
                () -> seckillService.purchase(2001L, "key")));
        verify(admissions).receipt(2001L, 1001L, "key");
        verify(admissions).accept(any(), eq("key"));
        verifyNoMoreInteractions(admissions);
    }

    @Test
    void rejectsAnInvalidRequestIdBeforeReservingStock() {
        assertEquals(ResultCode.PARAM_ERROR.getCode(), assertThrows(BizException.class,
                () -> seckillService.seckill(2001L, " ")).getCode());
        verifyNoInteractions(reservations, admissions);
    }

    @Test
    void propagatesProductAndOriginalRequestIdentityIntoTheDurableLedger() {
        when(activityService.getDetail(2001L)).thenReturn(activeActivity(2001L));
        when(idGenerator.nextIdStr()).thenReturn("candidate");
        when(admissions.accept(any(), eq("key"))).thenReturn("first-order");
        assertEquals(new SeckillReceipt("first-order", SeckillReceipt.State.DURABLY_ACCEPTED),
                seckillService.purchase(2001L, "key"));
        var message = ArgumentCaptor.forClass(SeckillOrderMessage.class);
        verify(admissions).accept(message.capture(), eq("key"));
        assertEquals("SKU-2026-001", message.getValue().getProductCode());
        assertEquals(SeckillOrderMessage.DURABLE_STOCK_BUCKET, message.getValue().getStockBucket());
        assertTrue(message.getValue().getDurableAdmission());
    }

    @Test
    void resultWaitsForTheAcceptedOrderEvenWhenAnOlderServerReturnsTheCancelledOrder() {
        OrderQueryResult previous = new OrderQueryResult();
        previous.setOrderId("previous");
        previous.setStatus(2);
        OrderQueryResult current = new OrderQueryResult();
        current.setOrderId("current");
        current.setStatus(0);
        when(orderFeignClient.findByActivity(2001L, 1001L, "current"))
                .thenReturn(R.ok(previous)).thenReturn(R.ok(null)).thenReturn(R.ok(current));

        assertNull(seckillService.result(2001L, "current").getOrderId());
        assertNull(seckillService.result(2001L, "current").getOrderId());
        assertEquals("current", seckillService.result(2001L, "current").getOrderId());
    }

    @Test
    void onlyReportsAReleaseForTheRequestedReceipt() {
        OrderQueryResult released = new OrderQueryResult();
        released.setReceiptOrderId("old");
        released.setReleaseReason(ReleaseReason.RESERVATION_EXPIRED);
        when(orderFeignClient.findByActivity(2001L, 1001L, "old")).thenReturn(R.ok(released));
        when(orderFeignClient.findByActivity(2001L, 1001L, "new")).thenReturn(R.ok(released));

        var result = seckillService.result(2001L, "old");
        assertNull(result.getOrderId());
        assertEquals("old", result.getReceiptOrderId());
        assertEquals(ReleaseReason.RESERVATION_EXPIRED, result.getReleaseReason());
        assertNull(seckillService.result(2001L, "new").getReleaseReason());
    }

    @Test
    void resultWithoutReceiptKeepsTheActivityLookupAndReportsCancellation() {
        OrderQueryResult previous = new OrderQueryResult();
        previous.setOrderId("previous");
        previous.setStatus(2);
        when(orderFeignClient.findByActivity(2001L, 1001L, null)).thenReturn(R.ok(previous));

        var result = seckillService.result(2001L, null);
        assertEquals("previous", result.getOrderId());
        assertEquals("订单已取消", result.getMessage());
        assertNull(result.getStockRestored());
        previous.setStockRestored(0);
        assertEquals(0, seckillService.result(2001L, null).getStockRestored());
        previous.setStockRestored(1);
        assertEquals(1, seckillService.result(2001L, null).getStockRestored());
    }

    @Test
    void unavailableOrderServiceIsDistinguishableFromAnOrderThatIsNotYetVisible() {
        var unavailable = new OrderFeignClientFallbackFactory().create(new RuntimeException("timeout"));
        when(orderFeignClient.findByActivity(2001L, 1001L, "current"))
                .thenReturn(unavailable.findByActivity(2001L, 1001L, "current"));

        BizException error = assertThrows(BizException.class, () -> seckillService.result(2001L, "current"));
        assertEquals(ResultCode.SYSTEM_ERROR.getCode(), error.getCode());
    }

    private SeckillActivity activeActivity(long id) {
        SeckillActivity a = new SeckillActivity();
        a.setId(id);
        a.setProductCode("SKU-2026-001");
        a.setProductName("iPhone");
        a.setSeckillPrice(new BigDecimal("5999.00"));
        a.setStartTime(LocalDateTime.now().minusHours(1));
        a.setEndTime(LocalDateTime.now().plusHours(1));
        return a;
    }
}
