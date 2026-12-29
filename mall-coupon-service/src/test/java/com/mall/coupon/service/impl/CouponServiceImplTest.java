package com.mall.coupon.service.impl;

import com.baomidou.mybatisplus.core.MybatisConfiguration;
import com.baomidou.mybatisplus.core.metadata.TableInfoHelper;
import com.baomidou.mybatisplus.extension.plugins.pagination.Page;
import com.mall.common.PageResult;
import com.mall.common.R;
import com.mall.common.ResultCode;
import com.mall.common.context.UserContext;
import com.mall.common.exception.BizException;
import com.mall.common.message.CouponClaimMessage;
import com.mall.common.metrics.BusinessMetrics;
import com.mall.common.util.IdGenerator;
import com.mall.coupon.cache.UserCouponCacheService;
import com.mall.coupon.domain.dto.CouponQuoteRequestDTO;
import com.mall.coupon.domain.dto.CouponQuoteResponseDTO;
import com.mall.coupon.domain.dto.CouponUseDTO;
import com.mall.coupon.domain.entity.CouponTemplate;
import com.mall.coupon.domain.entity.UserCoupon;
import com.mall.coupon.domain.enums.CouponEnums;
import com.mall.coupon.feign.OrderFeignClient;
import com.mall.coupon.mapper.UserCouponMapper;
import com.mall.coupon.service.CouponTemplateService;
import com.mall.coupon.service.CouponClaimReservations;
import org.apache.ibatis.builder.MapperBuilderAssistant;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.ArgumentMatchers;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.List;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class CouponServiceImplTest {

    private CouponTemplateService templateService;
    private UserCouponMapper userCouponMapper;
    private CouponClaimReservations reservations;
    private IdGenerator idGenerator;
    private OrderFeignClient orderFeignClient;
    private BusinessMetrics metrics;
    private KafkaTemplate<String, Object> kafkaTemplate;
    private UserCouponCacheService userCouponCacheService;
    private CouponServiceImpl couponService;
    private LegacyCouponClaimProducer legacy;
    private CouponIssueRequests requests;

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setUp() {
        TableInfoHelper.initTableInfo(
                new MapperBuilderAssistant(new MybatisConfiguration(), ""), UserCoupon.class);
        templateService = mock(CouponTemplateService.class);
        userCouponMapper = mock(UserCouponMapper.class);
        reservations = mock(CouponClaimReservations.class);
        when(reservations.beginDispatch(any())).thenReturn(true);
        idGenerator = mock(IdGenerator.class);
        orderFeignClient = mock(OrderFeignClient.class);
        metrics = mock(BusinessMetrics.class);
        kafkaTemplate = mock(KafkaTemplate.class);
        userCouponCacheService = mock(UserCouponCacheService.class);
        when(userCouponCacheService.listUnusedCoupons(anyLong(), any()))
                .thenAnswer(inv -> userCouponMapper.selectList(null));
        requests = mock(CouponIssueRequests.class);
        couponService = new CouponServiceImpl(requests, userCouponMapper, orderFeignClient, userCouponCacheService, null);
        legacy = new LegacyCouponClaimProducer(templateService, reservations, idGenerator, metrics, kafkaTemplate);
        UserContext.set(1001L);
    }

    @Test
    void unkeyedCallsUseTheSameDurableQuotaAsTheVersionedApi() {
        couponService.claim(19L);
        verify(requests).acceptUnkeyed(19L);
        org.mockito.Mockito.verifyNoInteractions(reservations, kafkaTemplate);
    }

    @AfterEach
    void tearDown() {
        UserContext.clear();
    }

    @Test
    void claim_shouldPropagateMaxDiscountCapAndProductScopeInMessage() {
        CouponTemplate tpl = activeTemplate(101L);
        tpl.setType(CouponEnums.TYPE_DISCOUNT);
        tpl.setDiscountValue(new BigDecimal("0.85"));
        tpl.setMaxDiscountAmount(new BigDecimal("200.00"));
        tpl.setTarget(CouponEnums.TARGET_PRODUCT);
        tpl.setProductCode("SKU-2026-001");
        when(templateService.getDetail(101L)).thenReturn(tpl);
        when(idGenerator.nextId()).thenReturn(9001L);
        SendResult<String, Object> sendResult = new SendResult<>(
                null,
                new RecordMetadata(new TopicPartition("coupon-claim-topic", 0), 0, 0, 0, 0, 0));
        when(kafkaTemplate.send(anyString(), eq("9001"), any()))
                .thenReturn(CompletableFuture.completedFuture(sendResult));

        legacy.claim(101L);

        ArgumentCaptor<CouponClaimMessage> msgCaptor = ArgumentCaptor.forClass(CouponClaimMessage.class);
        verify(kafkaTemplate).send(anyString(), eq("9001"), msgCaptor.capture());
        assertEquals(new BigDecimal("200.00"), msgCaptor.getValue().getMaxDiscountAmount());
        assertEquals(CouponEnums.TARGET_PRODUCT, msgCaptor.getValue().getTarget());
        assertEquals("SKU-2026-001", msgCaptor.getValue().getProductCode());
    }

    @Test
    void expiredReservationCannotStartAKafkaSend() {
        when(templateService.getDetail(100L)).thenReturn(activeTemplate(100L));
        when(reservations.beginDispatch(any())).thenReturn(false);
        BizException failure = assertThrows(BizException.class, () -> legacy.claim(100L));
        assertEquals(ResultCode.MQ_SEND_FAILED.getCode(), failure.getCode());
        org.mockito.Mockito.verifyNoInteractions(kafkaTemplate);
    }

    @Test
    void deniedReservationsNeverSendOrCountAsAcceptedClaims() {
        CouponTemplate template = activeTemplate(100L);
        when(templateService.getDetail(100L)).thenReturn(template);
        var denied = java.util.Map.of(-1L, ResultCode.COUPON_NOT_STARTED, -2L, ResultCode.COUPON_LIMIT_EXCEEDED,
                -3L, ResultCode.COUPON_SOLD_OUT, -4L, ResultCode.SYSTEM_ERROR, -5L, ResultCode.SYSTEM_ERROR);
        denied.forEach((reservation, expected) -> {
            when(reservations.reserve(any(), eq(template.getPerUserLimit()))).thenReturn(reservation);
            assertEquals(expected.getCode(), assertThrows(BizException.class, () -> legacy.claim(100L)).getCode());
        });
        org.mockito.Mockito.verifyNoInteractions(kafkaTemplate, metrics);
    }

    @Test
    void brokerTimeoutAfterConsumerClaimsPreservesTheOriginalReceipt() {
        CouponTemplate template = activeTemplate(100L);
        template.setMerchantId(31L);
        when(templateService.getDetail(100L)).thenReturn(template);
        when(idGenerator.nextId()).thenReturn(188L);
        when(kafkaTemplate.send(anyString(), eq("188"), any())).thenReturn(
                CompletableFuture.failedFuture(new java.util.concurrent.TimeoutException("ACK unknown")));
        when(reservations.releaseOrConfirmClaim(any())).thenReturn(true);
        legacy.claim(100L);
        var claim = ArgumentCaptor.forClass(CouponClaimMessage.class);
        verify(reservations).releaseOrConfirmClaim(claim.capture());
        assertEquals(188L, claim.getValue().getId());
        assertEquals(31L, claim.getValue().getMerchantId());
        verify(metrics).recordCouponClaim();
    }

    @Test
    void claim_shouldWriteTokenAndRollbackOnKafkaFailure() {
        CouponTemplate tpl = activeTemplate(100L);
        when(templateService.getDetail(100L)).thenReturn(tpl);
        when(idGenerator.nextId()).thenReturn(8888L);
        when(kafkaTemplate.send(anyString(), anyString(), any()))
                .thenReturn(CompletableFuture.failedFuture(new RuntimeException("broker down")));
        BizException ex = assertThrows(BizException.class, () -> legacy.claim(100L));
        assertEquals(ResultCode.MQ_SEND_FAILED.getCode(), ex.getCode());
        ArgumentCaptor<CouponClaimMessage> claim = ArgumentCaptor.forClass(CouponClaimMessage.class);
        verify(reservations).releaseOrConfirmClaim(claim.capture());
        verify(reservations).reserve(claim.getValue(), tpl.getPerUserLimit());
        assertEquals(8888L, claim.getValue().getId());
        assertTrue(claim.getValue().getReservationTracked());
    }

    @Test
    void quoteUsesPersistedMerchantAndAmountEvenWhenCallerSuppliesDifferentTerms() {
        UserCoupon owned = fixedCoupon(11L, new BigDecimal("2.00"), BigDecimal.ZERO, LocalDateTime.now().plusHours(1));
        UserCoupon other = fixedCoupon(12L, BigDecimal.ONE, BigDecimal.ZERO, LocalDateTime.now().plusHours(1));
        owned.setMerchantId(8L);
        other.setMerchantId(9L);
        when(userCouponMapper.selectList(any())).thenReturn(List.of(owned, other));
        var input = new CouponQuoteRequestDTO();
        input.setOrderId("one");
        input.setOrderAmount(new BigDecimal("9999"));
        var order = new com.mall.common.message.OrderQueryResult();
        order.setOrderId("one");
        order.setUserId(1001L);
        order.setMerchantId(9L);
        order.setTotalAmount(BigDecimal.TEN);
        when(orderFeignClient.getOrder("one", 1001L)).thenReturn(R.ok(order));
        var result = couponService.quoteCoupons(input);
        assertEquals(9L, result.getAvailableCoupons().get(0).getMerchantId());
        assertEquals(new BigDecimal("9.00"), result.getAvailableCoupons().get(0).getPayAmount());
        assertEquals(8L, result.getUnavailableCoupons().get(0).getMerchantId());
        order.setUserId(42L);
        assertThrows(BizException.class, () -> couponService.quoteCoupons(input));
    }

    @Test
    void focusedQuoteUsesOnlyVerifiedOrderTermsAndRechecksTheWalletEveryTime() {
        var key = java.util.HexFormat.of().formatHex(io.jsonwebtoken.Jwts.SIG.HS256.key().build().getEncoded());
        var context = new com.mall.common.pricing.OrderQuoteContext(key,
                new io.micrometer.core.instrument.simple.SimpleMeterRegistry());
        couponService.setQuoteContext(context);
        var row = new com.mall.common.message.OrderQueryResult();
        row.setOrderId("owned");
        row.setUserId(1001L);
        row.setMerchantId(17L);
        row.setStatus(0);
        row.setTotalAmount(BigDecimal.TEN);
        row.setProductCode("sku");
        var coupon = fixedCoupon(25L, BigDecimal.ONE, BigDecimal.ZERO, LocalDateTime.now().plusHours(1));
        coupon.setMerchantId(17L);
        when(userCouponMapper.selectByIdAndUser(25L, 1001L)).thenReturn(coupon);
        var input = new CouponQuoteRequestDTO();
        input.setOrderId("owned");
        input.setOrderAmount(new BigDecimal("910.00"));
        input.setProductCode("wrong");
        input.setUserCouponId("25");
        input.setQuoteContext(context.issue(row, 1001L, "owned"));
        assertNotNull(input.getQuoteContext());
        var item = couponService.quoteCoupons(input).getAvailableCoupons().get(0);
        assertEquals(new BigDecimal("9.00"), item.getPayAmount());
        coupon.setStatus(CouponEnums.COUPON_USED);
        assertTrue(couponService.quoteCoupons(input).getAvailableCoupons().isEmpty());
        org.mockito.Mockito.verifyNoInteractions(orderFeignClient);
        input.setOrderId("other");
        when(orderFeignClient.getOrder("other", 1001L)).thenReturn(R.ok(null));
        assertThrows(BizException.class, () -> couponService.quoteCoupons(input));
        verify(orderFeignClient).getOrder("other", 1001L);
        input.setOrderId("owned");
        input.setQuoteContext("malformed");
        when(orderFeignClient.getOrder("owned", 1001L)).thenReturn(R.ok(row));
        assertTrue(couponService.quoteCoupons(input).getAvailableCoupons().isEmpty());
        verify(orderFeignClient).getOrder("owned", 1001L);
    }

    @Test
    void focusedQuoteUsesOneOwnedCouponAndThePersistedOrderWithoutLoadingTheWallet() {
        var input = new CouponQuoteRequestDTO();
        input.setOrderId("focused");
        input.setOrderAmount(new BigDecimal("10000.00"));
        input.setUserCouponId("9007199254740997");
        var order = new com.mall.common.message.OrderQueryResult();
        order.setOrderId("focused");
        order.setUserId(1001L);
        order.setTotalAmount(BigDecimal.TEN);
        order.setMerchantId(9L);
        when(orderFeignClient.getOrder("focused", 1001L)).thenReturn(R.ok(order));
        var owned = fixedCoupon(9007199254740997L, BigDecimal.ONE, BigDecimal.ZERO, LocalDateTime.now().plusHours(1));
        owned.setMerchantId(9L);
        when(userCouponMapper.selectByIdAndUser(owned.getId(), 1001L)).thenReturn(owned);
        var result = couponService.quoteCoupons(input);
        assertEquals(1, result.getAvailableCoupons().size());
        assertEquals(owned.getId(), result.getAvailableCoupons().get(0).getUserCouponId());
        assertEquals(new BigDecimal("9.00"), result.getAvailableCoupons().get(0).getPayAmount());
        verify(userCouponMapper).selectByIdAndUser(owned.getId(), 1001L);
        org.mockito.Mockito.verifyNoInteractions(userCouponCacheService);
        owned.setMerchantId(8L);
        var unavailable = couponService.quoteCoupons(input);
        assertTrue(unavailable.getAvailableCoupons().isEmpty());
        assertEquals(1, unavailable.getUnavailableCoupons().size());
        order.setUserId(21L);
        assertThrows(BizException.class, () -> couponService.quoteCoupons(input));
    }

    @Test
    void focusedQuoteExcludesForeignConsumedExpiredMissingAndWrongCouponRows() {
        var input = new CouponQuoteRequestDTO();
        input.setOrderId("focused");
        input.setUserCouponId("15");
        var order = new com.mall.common.message.OrderQueryResult();
        order.setOrderId("focused");
        order.setUserId(1001L);
        order.setTotalAmount(BigDecimal.TEN);
        when(orderFeignClient.getOrder("focused", 1001L)).thenReturn(R.ok(order));
        var future = LocalDateTime.now().plusHours(1);
        var foreign = fixedCoupon(15L, BigDecimal.ONE, BigDecimal.ZERO, future);
        foreign.setUserId(1002L);
        var consumed = fixedCoupon(15L, BigDecimal.ONE, BigDecimal.ZERO, future);
        consumed.setStatus(1);
        var expired = fixedCoupon(15L, BigDecimal.ONE, BigDecimal.ZERO, future.minusDays(1));
        var wrong = fixedCoupon(16L, BigDecimal.ONE, BigDecimal.ZERO, future);
        when(userCouponMapper.selectByIdAndUser(15L, 1001L)).thenReturn(foreign, consumed, expired, wrong, null);
        for (int attempt = 0; attempt < 5; attempt++) {
            var quote = couponService.quoteCoupons(input);
            assertTrue(quote.getAvailableCoupons().isEmpty());
            assertTrue(quote.getUnavailableCoupons().isEmpty());
        }
        org.mockito.Mockito.verifyNoInteractions(userCouponCacheService);
        org.mockito.Mockito.verify(userCouponMapper, org.mockito.Mockito.times(5)).selectByIdAndUser(15L, 1001L);
    }

    @Test
    void selectedCouponPreservesTheFullWalletPriceButReturnsOnlyThatCandidate() throws Exception {
        var input = new CouponQuoteRequestDTO();
        input.setOrderId("candidate");
        var order = new com.mall.common.message.OrderQueryResult();
        order.setOrderId("candidate");
        order.setUserId(1001L);
        order.setTotalAmount(new BigDecimal("199.99"));
        when(orderFeignClient.getOrder("candidate", 1001L)).thenReturn(R.ok(order));
        var expires = LocalDateTime.now().plusDays(1);
        var wallet = java.util.stream.LongStream.rangeClosed(1, 1024)
                .mapToObj(id -> fixedCoupon(id, BigDecimal.ONE, BigDecimal.ZERO, expires)).toList();
        when(userCouponMapper.selectList(any())).thenReturn(wallet);
        when(userCouponMapper.selectByIdAndUser(999L, 1001L)).thenReturn(wallet.get(998));
        var all = couponService.quoteCoupons(input);
        input.setUserCouponId("999");
        var selected = couponService.quoteCoupons(input);
        assertEquals(1024, all.getAvailableCoupons().size());
        assertEquals(1, selected.getAvailableCoupons().size());
        assertEquals(all.getAvailableCoupons().get(998), selected.getAvailableCoupons().get(0));
        verify(userCouponCacheService).listUnusedCoupons(eq(1001L), any());
        var json = new com.fasterxml.jackson.databind.ObjectMapper().findAndRegisterModules();
        int fullBytes = json.writeValueAsBytes(all).length;
        int selectedBytes = json.writeValueAsBytes(selected).length;
        assertTrue(500L * selectedBytes < fullBytes);
    }

    @Test
    void malformedFocusNeverFallsBackToWalletOrAnUnverifiedPrice() {
        var input = new CouponQuoteRequestDTO();
        input.setOrderAmount(BigDecimal.TEN);
        input.setUserCouponId("15");
        assertThrows(BizException.class, () -> couponService.quoteCoupons(input));
        input.setOrderId("focused");
        for (String invalid : List.of("", "0", "-3", "1.2", " 9", "+1", "012", "9223372036854775808")) {
            input.setUserCouponId(invalid);
            assertThrows(BizException.class, () -> couponService.quoteCoupons(input));
        }
        org.mockito.Mockito.verifyNoInteractions(userCouponCacheService, userCouponMapper, orderFeignClient);
    }

    @Test
    void quoteCoupons_shouldSortAvailableByDiscountDescAndExpireAscWithUnavailableReasons() {
        LocalDateTime now = LocalDateTime.now();
        UserCoupon fixedEarlier = fixedCoupon(1L, new BigDecimal("20.00"), new BigDecimal("100.00"), now.plusDays(1));
        UserCoupon fixedLater = fixedCoupon(2L, new BigDecimal("20.00"), new BigDecimal("100.00"), now.plusDays(5));
        UserCoupon cappedDiscount = new UserCoupon();
        cappedDiscount.setId(3L);
        cappedDiscount.setUserId(1001L);
        cappedDiscount.setTemplateId(102L);
        cappedDiscount.setCouponName("8折封顶150");
        cappedDiscount.setType(CouponEnums.TYPE_DISCOUNT);
        cappedDiscount.setDiscountValue(new BigDecimal("0.80"));
        cappedDiscount.setMaxDiscountAmount(new BigDecimal("150.00"));
        cappedDiscount.setThreshold(BigDecimal.ZERO);
        cappedDiscount.setTarget(CouponEnums.TARGET_ALL);
        cappedDiscount.setStatus(CouponEnums.COUPON_UNUSED);
        cappedDiscount.setExpireTime(now.plusDays(3));

        UserCoupon wrongProduct = fixedCoupon(4L, new BigDecimal("50.00"), BigDecimal.ZERO, now.plusDays(2));
        wrongProduct.setTarget(CouponEnums.TARGET_PRODUCT);
        wrongProduct.setProductCode("SKU-OTHER");

        UserCoupon highThreshold = fixedCoupon(5L, new BigDecimal("100.00"), new BigDecimal("5000.00"), now.plusDays(4));

        when(userCouponMapper.selectList(any())).thenReturn(
                List.of(fixedLater, cappedDiscount, fixedEarlier, wrongProduct, highThreshold));

        CouponQuoteRequestDTO req = new CouponQuoteRequestDTO();
        req.setOrderAmount(new BigDecimal("1000.00"));
        req.setProductCode("SKU-2026-001");

        CouponQuoteResponseDTO resp = couponService.quoteCoupons(req);
        assertEquals(3, resp.getAvailableCoupons().size());
        assertEquals(2, resp.getUnavailableCoupons().size());

        assertEquals(3L, resp.getAvailableCoupons().get(0).getUserCouponId());
        assertEquals(new BigDecimal("150.00"), resp.getAvailableCoupons().get(0).getDiscountAmount());
        assertEquals(new BigDecimal("850.00"), resp.getAvailableCoupons().get(0).getPayAmount());
        assertTrue(resp.getAvailableCoupons().get(0).isAvailable());

        assertEquals(1L, resp.getAvailableCoupons().get(1).getUserCouponId());
        assertEquals(2L, resp.getAvailableCoupons().get(2).getUserCouponId());

        assertEquals(4L, resp.getUnavailableCoupons().get(0).getUserCouponId());
        assertFalse(resp.getUnavailableCoupons().get(0).isAvailable());
        assertEquals(ResultCode.COUPON_PRODUCT_NOT_MATCHED.getMessage(),
                resp.getUnavailableCoupons().get(0).getUnavailableReason());
    }

    @Test
    void useCoupon_shouldForwardToOrderApplyCouponAndPropagateErrors() {
        when(orderFeignClient.applyCoupon("ORD-1", 1001L, 10L)).thenReturn(R.ok());

        CouponUseDTO dto = new CouponUseDTO();
        dto.setOrderId("ORD-1");
        dto.setUserCouponId(10L);
        couponService.useCoupon(dto);
        verify(orderFeignClient).applyCoupon("ORD-1", 1001L, 10L);

        when(orderFeignClient.applyCoupon("ORD-2", 1001L, 11L))
                .thenReturn(R.fail(ResultCode.ORDER_COUPON_ALREADY_APPLIED.getCode(), "订单已绑定优惠券"));
        CouponUseDTO conflictDto = new CouponUseDTO();
        conflictDto.setOrderId("ORD-2");
        conflictDto.setUserCouponId(11L);
        BizException bizEx = assertThrows(BizException.class, () -> couponService.useCoupon(conflictDto));
        assertEquals(ResultCode.ORDER_COUPON_ALREADY_APPLIED.getCode(), bizEx.getCode());

        when(orderFeignClient.applyCoupon("ORD-3", 1001L, 12L))
                .thenThrow(new RuntimeException("order service down"));
        CouponUseDTO downDto = new CouponUseDTO();
        downDto.setOrderId("ORD-3");
        downDto.setUserCouponId(12L);
        BizException downEx = assertThrows(BizException.class, () -> couponService.useCoupon(downDto));
        assertEquals(ResultCode.SYSTEM_ERROR.getCode(), downEx.getCode());
    }

    @Test
    void pageMyCouponsAndCachedUnusedList_shouldReturnExpectedResults() {
        UserCoupon c1 = fixedCoupon(1L, new BigDecimal("20.00"), new BigDecimal("100.00"),
                LocalDateTime.now().plusDays(1));
        c1.setCreateTime(LocalDateTime.now().minusMinutes(5));
        Page<UserCoupon> mpPage = new Page<>(1, 10);
        mpPage.setTotal(1);
        mpPage.setRecords(List.of(c1));
        when(userCouponMapper.selectPage(ArgumentMatchers.<Page<UserCoupon>>any(), any())).thenReturn(mpPage);

        PageResult<UserCoupon> paged = couponService.pageMyCoupons(0L, 200L, CouponEnums.COUPON_UNUSED);
        assertEquals(1L, paged.getTotal());
        assertEquals(1, paged.getRecords().size());

        when(userCouponCacheService.listUnusedCoupons(eq(1001L), any(LocalDateTime.class))).thenReturn(List.of(c1));
        assertEquals(1, couponService.listMyCoupons(CouponEnums.COUPON_UNUSED).size());
        verify(userCouponCacheService).listUnusedCoupons(eq(1001L), any(LocalDateTime.class));
    }

    private UserCoupon fixedCoupon(long id, BigDecimal discount, BigDecimal threshold, LocalDateTime expire) {
        UserCoupon c = new UserCoupon();
        c.setId(id);
        c.setUserId(1001L);
        c.setTemplateId(100L);
        c.setCouponName("满减券");
        c.setType(CouponEnums.TYPE_FIXED);
        c.setDiscountValue(discount);
        c.setThreshold(threshold);
        c.setTarget(CouponEnums.TARGET_ALL);
        c.setStatus(CouponEnums.COUPON_UNUSED);
        c.setExpireTime(expire);
        return c;
    }

    private CouponTemplate activeTemplate(long id) {
        CouponTemplate t = new CouponTemplate();
        t.setId(id);
        t.setName("满100减20");
        t.setType(CouponEnums.TYPE_FIXED);
        t.setDiscountValue(new BigDecimal("20.00"));
        t.setThreshold(new BigDecimal("100.00"));
        t.setTarget(CouponEnums.TARGET_ALL);
        t.setPerUserLimit(1);
        t.setValidDays(7);
        t.setStartTime(LocalDateTime.now().minusHours(1));
        t.setEndTime(LocalDateTime.now().plusDays(1));
        return t;
    }
}
