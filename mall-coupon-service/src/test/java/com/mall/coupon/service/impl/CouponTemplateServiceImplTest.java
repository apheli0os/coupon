package com.mall.coupon.service.impl;

import com.baomidou.mybatisplus.core.MybatisConfiguration;
import com.baomidou.mybatisplus.core.metadata.TableInfoHelper;
import com.baomidou.mybatisplus.extension.plugins.pagination.Page;
import com.mall.common.PageResult;
import com.mall.common.ResultCode;
import com.mall.common.cache.MultiLevelCache;
import com.mall.common.constants.CommonConstant;
import com.mall.common.constants.RedisKey;
import com.mall.common.context.UserContext;
import com.mall.common.exception.BizException;
import com.mall.common.util.IdGenerator;
import com.mall.common.util.LuaScriptExecutor;
import com.mall.coupon.cache.CouponTemplateBloomFilter;
import com.mall.coupon.domain.dto.CouponTemplateCreateDTO;
import com.mall.coupon.domain.dto.CouponTemplatePageQueryDTO;
import com.mall.coupon.domain.entity.CouponTemplate;
import com.mall.coupon.domain.entity.CouponTemplateAuditLog;
import com.mall.coupon.domain.enums.CouponEnums;
import com.mall.coupon.mapper.CouponStockOperationMapper;
import com.mall.coupon.mapper.CouponTemplateAuditLogMapper;
import com.mall.coupon.mapper.CouponTemplateMapper;
import com.mall.coupon.service.CouponStockOperations;
import com.mall.coupon.service.CouponTemplateAuditService;
import com.mall.coupon.service.CouponMerchantAccess;
import com.baomidou.mybatisplus.core.conditions.query.LambdaQueryWrapper;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.ibatis.builder.MapperBuilderAssistant;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.ArgumentMatchers;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;
import org.springframework.transaction.TransactionStatus;
import org.springframework.transaction.support.TransactionCallback;
import org.springframework.transaction.support.TransactionTemplate;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class CouponTemplateServiceImplTest {

    private CouponTemplateMapper templateMapper;
    private StringRedisTemplate stringRedisTemplate;
    private ValueOperations<String, String> valueOps;
    private RedissonClient redissonClient;
    private RLock rLock;
    private IdGenerator idGenerator;
    private MultiLevelCache multiLevelCache;
    private TransactionTemplate transactionTemplate;
    private LuaScriptExecutor luaExecutor;
    private CouponTemplateBloomFilter bloomFilter;
    private CouponTemplateAuditService auditService;
    private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
    private final CouponStockOperationMapper operations = mock();
    private final CouponTemplateAuditLogMapper audits = mock();
    private CouponTemplateServiceImpl service;

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setUp() throws Exception {
        TableInfoHelper.initTableInfo(
                new MapperBuilderAssistant(new MybatisConfiguration(), ""), CouponTemplate.class);
        templateMapper = mock(CouponTemplateMapper.class);
        stringRedisTemplate = mock(StringRedisTemplate.class);
        valueOps = mock(ValueOperations.class);
        when(stringRedisTemplate.opsForValue()).thenReturn(valueOps);
        redissonClient = mock(RedissonClient.class);
        rLock = mock(RLock.class);
        when(redissonClient.getLock(anyString())).thenReturn(rLock);
        when(rLock.tryLock(anyLong(), anyLong(), any(TimeUnit.class))).thenReturn(true);
        when(rLock.tryLock(anyLong(), any(TimeUnit.class))).thenReturn(true);
        when(rLock.isHeldByCurrentThread()).thenReturn(true);
        idGenerator = mock(IdGenerator.class);
        multiLevelCache = mock(MultiLevelCache.class);
        transactionTemplate = mock(TransactionTemplate.class);
        when(transactionTemplate.execute(any())).thenAnswer(inv -> {
            TransactionCallback<?> cb = inv.getArgument(0);
            return cb.doInTransaction(mock(TransactionStatus.class));
        });
        doAnswer(inv -> {
            Consumer<TransactionStatus> cb = inv.getArgument(0);
            cb.accept(mock(TransactionStatus.class));
            return null;
        }).when(transactionTemplate).executeWithoutResult(any());
        luaExecutor = mock(LuaScriptExecutor.class);
        bloomFilter = mock(CouponTemplateBloomFilter.class);
        when(bloomFilter.mightContain(anyLong())).thenReturn(true);
        auditService = mock(CouponTemplateAuditService.class);
        var access = mock(CouponMerchantAccess.class);
        when(access.issuerForManagement()).thenReturn(null);
        when(access.visibleTemplates()).thenAnswer(inv -> new LambdaQueryWrapper<CouponTemplate>());
        var stock = new CouponStockOperations(operations, mock(), templateMapper, audits, access, idGenerator,
                redissonClient, transactionTemplate, luaExecutor, multiLevelCache, registry);
        service = new CouponTemplateServiceImpl(
                templateMapper, stringRedisTemplate, redissonClient,
                idGenerator, multiLevelCache, transactionTemplate, luaExecutor,
                bloomFilter, auditService, access, stock);
    }

    @AfterEach
    void clearContext() {
        registry.close();
        UserContext.clear();
    }

    @Test
    void redisWindowHasSecondPrecisionWhileOrdinaryTemplatesKeepTheirTimes() {
        var input = new CouponTemplateCreateDTO();
        var time = LocalDateTime.of(2026, 1, 1, 14, 0, 0, 500000000);
        input.setStartTime(time);
        input.setEndTime(time.plusSeconds(2));
        assertEquals(time, input.issuanceStart());
        assertEquals(time.plusSeconds(2), input.issuanceEnd());
        input.setRedisIssuance(true);
        assertEquals(time.withNano(0), input.issuanceStart());
        assertEquals(time.withNano(0).plusSeconds(2), input.issuanceEnd());
        var template = new CouponTemplate();
        assertFalse(template.usesRedisInventory());
        template.setRedisIssueEpoch("origin");
        assertTrue(template.usesRedisInventory());
    }

    @Test
    void redisCreationRequiresTheProfileAndSeedsBeforeWritingTheTemplate() {
        var input = new CouponTemplateCreateDTO();
        input.setRedisIssuance(true);
        input.setName("Redis wallet");
        input.setType(CouponEnums.TYPE_FIXED);
        input.setDiscountValue(BigDecimal.ONE);
        input.setTotal(3);
        input.setStartTime(LocalDateTime.now().plusHours(1));
        input.setEndTime(LocalDateTime.now().plusHours(2));
        when(idGenerator.nextId()).thenReturn(3102L);
        assertEquals(ResultCode.PARAM_ERROR.getCode(), assertThrows(BizException.class, () -> service.create(input)).getCode());
        var redisWallet = mock(RedisCouponWallet.class);
        service.configureRedisWallet(redisWallet);
        assertEquals(3102L, service.create(input));
        var order = org.mockito.Mockito.inOrder(redisWallet, templateMapper);
        order.verify(redisWallet).seed(any(CouponTemplate.class));
        order.verify(templateMapper).insert(any(CouponTemplate.class));
    }

    @Test
    void redisPreheatOpensOnlyRedisAndStartedDraftMustCommitItsSqlActivation() {
        long id = 3101L;
        var redisWallet = mock(RedisCouponWallet.class);
        service.configureRedisWallet(redisWallet);
        var template = new CouponTemplate();
        template.setId(id);
        template.setStatus(CouponEnums.TEMPLATE_DRAFT);
        template.setStartTime(LocalDateTime.now().plusHours(1));
        template.setEndTime(LocalDateTime.now().plusHours(2));
        when(redisWallet.selected(id)).thenReturn(template);
        service.publish(id);
        verify(redisWallet).open(template);
        verify(templateMapper, never()).updateStatusIfMatch(anyLong(), anyInt(), anyInt(), any());
        template.setStartTime(LocalDateTime.now().minusMinutes(1));
        when(templateMapper.updateStatusIfMatch(eq(id), eq(CouponEnums.TEMPLATE_DRAFT), eq(CouponEnums.TEMPLATE_ACTIVE), any()))
                .thenReturn(0, 1);
        assertEquals(ResultCode.SYSTEM_ERROR.getCode(), assertThrows(BizException.class, () -> service.publish(id)).getCode());
        service.publish(id);
        verify(templateMapper, org.mockito.Mockito.times(2))
                .updateStatusIfMatch(eq(id), eq(CouponEnums.TEMPLATE_DRAFT), eq(CouponEnums.TEMPLATE_ACTIVE), any());
        verify(luaExecutor, never()).execute(anyString(), anyList(), any(Object[].class));
    }

    @Test
    void create_shouldPersistCapAndProductScopeForValidTemplates() {
        when(idGenerator.nextId()).thenReturn(2001L);
        CouponTemplateCreateDTO dto = new CouponTemplateCreateDTO();
        dto.setName("指定商品85折券");
        dto.setType(CouponEnums.TYPE_DISCOUNT);
        dto.setDiscountValue(new BigDecimal("0.85"));
        dto.setMaxDiscountAmount(new BigDecimal("200.00"));
        dto.setThreshold(new BigDecimal("100.00"));
        dto.setTarget(CouponEnums.TARGET_PRODUCT);
        dto.setProductCode(" SKU-2026-001 ");
        dto.setTotal(500);
        dto.setPerUserLimit(1);
        dto.setValidDays(7);
        dto.setStartTime(LocalDateTime.now().plusHours(1));
        dto.setEndTime(LocalDateTime.now().plusDays(1));

        Long id = service.create(dto);
        assertEquals(2001L, id);

        ArgumentCaptor<CouponTemplate> captor = ArgumentCaptor.forClass(CouponTemplate.class);
        verify(templateMapper).insert(captor.capture());
        assertEquals(new BigDecimal("200.00"), captor.getValue().getMaxDiscountAmount());
        assertEquals(CouponEnums.TARGET_PRODUCT, captor.getValue().getTarget());
        assertEquals("SKU-2026-001", captor.getValue().getProductCode());

        CouponTemplateCreateDTO fixedDto = new CouponTemplateCreateDTO();
        fixedDto.setName("满减券");
        fixedDto.setType(CouponEnums.TYPE_FIXED);
        fixedDto.setDiscountValue(new BigDecimal("20.00"));
        fixedDto.setTarget(CouponEnums.TARGET_ALL);
        fixedDto.setProductCode("IGNORED");
        fixedDto.setTotal(100);
        fixedDto.setStartTime(LocalDateTime.now().plusHours(1));
        fixedDto.setEndTime(LocalDateTime.now().plusDays(1));
        service.create(fixedDto);
        verify(templateMapper, org.mockito.Mockito.times(2)).insert(captor.capture());
        assertNull(captor.getValue().getProductCode());
    }

    @Test
    void create_shouldRejectInvalidDiscountRateMissingCapAndMissingProductCode() {
        CouponTemplateCreateDTO badRate = new CouponTemplateCreateDTO();
        badRate.setName("非法折扣券");
        badRate.setType(CouponEnums.TYPE_DISCOUNT);
        badRate.setDiscountValue(new BigDecimal("1.50"));
        badRate.setMaxDiscountAmount(new BigDecimal("50.00"));
        badRate.setTotal(100);
        badRate.setPerUserLimit(1);
        badRate.setValidDays(7);
        badRate.setStartTime(LocalDateTime.now().plusHours(1));
        badRate.setEndTime(LocalDateTime.now().plusDays(1));

        BizException exRate = assertThrows(BizException.class, () -> service.create(badRate));
        assertEquals(ResultCode.PARAM_ERROR.getCode(), exRate.getCode());

        CouponTemplateCreateDTO missingCap = new CouponTemplateCreateDTO();
        missingCap.setName("无封顶折扣券");
        missingCap.setType(CouponEnums.TYPE_DISCOUNT);
        missingCap.setDiscountValue(new BigDecimal("0.80"));
        missingCap.setTotal(100);
        missingCap.setStartTime(LocalDateTime.now().plusHours(1));
        missingCap.setEndTime(LocalDateTime.now().plusDays(1));

        BizException exCap = assertThrows(BizException.class, () -> service.create(missingCap));
        assertEquals(ResultCode.PARAM_ERROR.getCode(), exCap.getCode());

        CouponTemplateCreateDTO missingProduct = new CouponTemplateCreateDTO();
        missingProduct.setName("缺少商品编码");
        missingProduct.setType(CouponEnums.TYPE_FIXED);
        missingProduct.setDiscountValue(new BigDecimal("20.00"));
        missingProduct.setTarget(CouponEnums.TARGET_PRODUCT);
        missingProduct.setTotal(100);
        missingProduct.setStartTime(LocalDateTime.now().plusHours(1));
        missingProduct.setEndTime(LocalDateTime.now().plusDays(1));

        BizException exProduct = assertThrows(BizException.class, () -> service.create(missingProduct));
        assertEquals(ResultCode.PARAM_ERROR.getCode(), exProduct.getCode());
    }

    @Test
    void publish_shouldNotResetStockOrDeleteClaimHashWhenAlreadyActiveAndPreheated() {
        CouponTemplate t = new CouponTemplate();
        t.setId(1001L);
        t.setTotal(1000);
        t.setReceived(50);
        t.setStatus(CouponEnums.TEMPLATE_ACTIVE);
        t.setStartTime(LocalDateTime.now().minusHours(1));
        t.setEndTime(LocalDateTime.now().plusDays(1));
        when(templateMapper.findForPublish(1001L)).thenReturn(t);
        when(luaExecutor.parse(anyList())).thenReturn(new long[]{1, 919});

        service.publish(1001L);

        verify(valueOps, never()).set(eq(RedisKey.couponStock(1001L)), anyString(), any(Duration.class));
        verify(stringRedisTemplate, never()).delete(RedisKey.couponClaimHash(1001L));
        verify(luaExecutor).execute(eq(LuaScriptExecutor.SCRIPT_COUPON_PUBLISH),
                anyList(), eq("prepare"), eq(0), eq(1000), anyLong());
        verify(luaExecutor).execute(eq(LuaScriptExecutor.SCRIPT_COUPON_PUBLISH),
                anyList(), eq("activate"), eq(0), eq(0), anyLong());
        verify(rLock).unlock();
    }

    @Test
    void frozenInventoryOrLostDraftTransitionNeverOpensClaims() {
        var template = new CouponTemplate();
        template.setId(801L);
        template.setStatus(CouponEnums.TEMPLATE_DRAFT);
        template.setReceived(0);
        template.setTotal(10);
        template.setStartTime(LocalDateTime.now().minusMinutes(1));
        template.setEndTime(LocalDateTime.now().plusHours(1));
        when(templateMapper.findForPublish(801L)).thenReturn(template);
        when(luaExecutor.parse(anyList())).thenReturn(new long[]{-1, 0}, new long[]{1, 10});
        assertEquals(ResultCode.SYSTEM_ERROR.getCode(), assertThrows(BizException.class, () -> service.publish(801L)).getCode());
        verify(templateMapper, never()).updateStatusIfMatch(anyLong(), anyInt(), anyInt(), any());
        when(templateMapper.updateStatusIfMatch(eq(801L), eq(CouponEnums.TEMPLATE_DRAFT),
                eq(CouponEnums.TEMPLATE_ACTIVE), any())).thenReturn(0);
        assertEquals(ResultCode.SYSTEM_ERROR.getCode(), assertThrows(BizException.class, () -> service.publish(801L)).getCode());
        verify(luaExecutor, never()).execute(eq(LuaScriptExecutor.SCRIPT_COUPON_PUBLISH),
                anyList(), eq("activate"), eq(0), eq(0), anyLong());
        verify(auditService, never()).record(anyLong(), eq("PUBLISH"), anyString());
    }

    @Test
    void publish_shouldRejectTerminatedTemplate() {
        CouponTemplate t = new CouponTemplate();
        t.setId(1001L);
        t.setStatus(CouponEnums.TEMPLATE_ENDED);
        t.setStartTime(LocalDateTime.now().minusHours(1));
        t.setEndTime(LocalDateTime.now().plusDays(1));
        when(templateMapper.findForPublish(1001L)).thenReturn(t);

        BizException ex = assertThrows(BizException.class, () -> service.publish(1001L));
        assertEquals(ResultCode.COUPON_ENDED.getCode(), ex.getCode());
    }

    @Test
    void increaseStock_shouldUpdateDbIncrementPresentRedisAndInvalidateCache() {
        UserContext.set(81L, CommonConstant.ROLE_ADMIN);
        CouponTemplate active = new CouponTemplate();
        active.setId(1001L);
        active.setTotal(100);
        active.setReceived(7);
        active.setStatus(CouponEnums.TEMPLATE_ACTIVE);
        active.setEndTime(LocalDateTime.now().plusDays(1));
        when(templateMapper.findForPublish(1001L)).thenReturn(active);
        when(templateMapper.increaseTotal(1001L, 50)).thenAnswer(call -> {
            active.setTotal(150);
            return 1;
        });
        when(operations.lastTotal(1001L)).thenReturn(100);
        when(operations.insert(any(), anyString())).thenReturn(1);
        when(audits.insert(any(CouponTemplateAuditLog.class))).thenReturn(1);
        when(luaExecutor.execute(anyString(), anyList(), any(Object[].class))).thenReturn(List.of(1L, 143L));
        when(operations.applied(anyString())).thenReturn(1);

        service.increaseStock(1001L, 50);

        verify(templateMapper).increaseTotal(1001L, 50);
        verify(luaExecutor).execute(eq(LuaScriptExecutor.SCRIPT_COUPON_STOCK_INCR_IF_PRESENT),
                eq(List.of(RedisKey.couponStock(1001L), RedisKey.couponStatus(1001L), RedisKey.couponClaimHash(1001L),
                        RedisKey.couponClaimPayloads(1001L), RedisKey.couponClaimsDue(1001L), RedisKey.couponClaimRevision(1001L),
                        RedisKey.couponStockTotal(1001L))),
                eq("apply"), eq(100), eq(150), eq(150), eq(7), eq(1), anyLong());
        verify(operations).applied(anyString());
        verify(audits).insert(any(CouponTemplateAuditLog.class));
        verify(multiLevelCache).invalidate(RedisKey.couponTemplateCache(1001L));
    }

    @Test
    void increaseStock_shouldRejectInvalidDeltaAndEndedTemplate() {
        UserContext.set(81L, CommonConstant.ROLE_ADMIN);
        BizException badDelta = assertThrows(BizException.class, () -> service.increaseStock(1001L, 0));
        assertEquals(ResultCode.PARAM_ERROR.getCode(), badDelta.getCode());

        CouponTemplate ended = new CouponTemplate();
        ended.setId(1002L);
        ended.setStatus(CouponEnums.TEMPLATE_ENDED);
        ended.setEndTime(LocalDateTime.now().plusDays(1));
        when(templateMapper.findForPublish(1002L)).thenReturn(ended);

        BizException endedEx = assertThrows(BizException.class, () -> service.increaseStock(1002L, 10));
        assertEquals(ResultCode.COUPON_ENDED.getCode(), endedEx.getCode());
        verify(luaExecutor, never()).execute(anyString(), anyList(), any());
    }

    @Test
    void terminate_shouldEndTemplateSetRedisStatusAndInvalidateCache() {
        CouponTemplate active = new CouponTemplate();
        active.setId(1003L);
        active.setStatus(CouponEnums.TEMPLATE_ACTIVE);
        active.setEndTime(LocalDateTime.now().plusDays(1));
        when(templateMapper.selectById(1003L)).thenReturn(active);

        service.terminate(1003L);

        verify(templateMapper).terminate(1003L);
        verify(valueOps).set(eq(RedisKey.couponStatus(1003L)), eq(RedisKey.STATUS_ENDED), any(Duration.class));
        verify(multiLevelCache).invalidate(RedisKey.couponTemplateCache(1003L));

        CouponTemplate alreadyEnded = new CouponTemplate();
        alreadyEnded.setId(1004L);
        alreadyEnded.setStatus(CouponEnums.TEMPLATE_ENDED);
        alreadyEnded.setEndTime(LocalDateTime.now().plusDays(1));
        when(templateMapper.selectById(1004L)).thenReturn(alreadyEnded);
        service.terminate(1004L);
        verify(templateMapper, never()).terminate(1004L);
    }

    @Test
    void pageQuery_shouldReturnPagedResultAndClampBounds() {
        CouponTemplate tpl = new CouponTemplate();
        tpl.setId(1001L);
        tpl.setName("新人满100减20");
        Page<CouponTemplate> mpPage = new Page<>(1, 100);
        mpPage.setTotal(1);
        mpPage.setRecords(List.of(tpl));
        when(templateMapper.selectPage(ArgumentMatchers.<Page<CouponTemplate>>any(), any())).thenReturn(mpPage);

        CouponTemplatePageQueryDTO query = new CouponTemplatePageQueryDTO();
        query.setPageNum(-1);
        query.setPageSize(999);
        query.setName("新人");
        query.setType(CouponEnums.TYPE_FIXED);

        PageResult<CouponTemplate> result = service.pageQuery(query);
        assertEquals(1L, result.getTotal());
        assertEquals(1, result.getRecords().size());
        assertEquals(1001L, result.getRecords().get(0).getId());
    }

    @Test
    void getDetailAndListAudits_shouldRespectBloomFilterAndDelegateAuditService() {
        when(bloomFilter.mightContain(404L)).thenReturn(false);
        assertNull(service.getDetail(404L));
        verify(multiLevelCache, never()).get(anyString(), any(), any(), any());

        CouponTemplateAuditLog logEntry = new CouponTemplateAuditLog();
        logEntry.setId(9001L);
        when(auditService.listByTemplate(1001L)).thenReturn(List.of(logEntry));
        assertEquals(1, service.listAudits(1001L).size());
    }
}
