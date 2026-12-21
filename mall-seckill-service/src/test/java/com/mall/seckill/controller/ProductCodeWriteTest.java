package com.mall.seckill.controller;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.mall.common.ResultCode;
import com.mall.common.cache.MultiLevelCache;
import com.mall.common.constants.CommonConstant;
import com.mall.common.context.UserContext;
import com.mall.common.exception.BizException;
import com.mall.common.exception.GlobalExceptionHandler;
import com.mall.common.util.IdGenerator;
import com.mall.common.util.LuaScriptExecutor;
import com.mall.seckill.config.SeckillAdmissionProperties;
import com.mall.seckill.domain.dto.SeckillActivityCreateDTO;
import com.mall.seckill.domain.entity.SeckillActivity;
import com.mall.seckill.domain.vo.CatalogSku;
import com.mall.seckill.mapper.AdmissionMapper;
import com.mall.seckill.mapper.SeckillActivityMapper;
import com.mall.seckill.mapper.SkuInventoryMapper;
import com.mall.seckill.service.AdmissionBacklog;
import com.mall.seckill.service.AdmissionInventory;
import com.mall.seckill.service.LegacyActivityList;
import com.mall.seckill.service.SeckillSoldOutGate;
import com.mall.seckill.service.SkuSales;
import com.mall.seckill.service.impl.SeckillActivityServiceImpl;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullAndEmptySource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.redisson.api.RedissonClient;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.ResultActions;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.web.bind.MethodArgumentNotValidException;

import java.math.BigDecimal;
import java.util.LinkedHashMap;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;
import static org.springframework.http.MediaType.APPLICATION_JSON;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

class ProductCodeWriteTest {

    private static final String SKUS = "/api/seckill/skus";
    private static final String ACTIVITIES = "/api/seckill/activities";
    private final ObjectMapper json = new ObjectMapper().findAndRegisterModules();
    private final SkuInventoryMapper rows = mock(SkuInventoryMapper.class);
    private final AdmissionMapper admissions = mock(AdmissionMapper.class);
    private final SeckillActivityMapper activityRows = mock(SeckillActivityMapper.class);
    private final IdGenerator ids = mock(IdGenerator.class);
    private final SkuSales sales = new SkuSales(rows, admissions, ids, json, mock(AdmissionBacklog.class));
    private final SeckillActivityServiceImpl activities = new SeckillActivityServiceImpl(
            activityRows, mock(LuaScriptExecutor.class), mock(RedissonClient.class), ids, mock(MultiLevelCache.class),
            mock(TransactionTemplate.class), admissions, mock(AdmissionInventory.class), sales,
            new SeckillAdmissionProperties(SeckillAdmissionProperties.Mode.SQL_DURABLE), mock(SeckillSoldOutGate.class));
    private final MockMvc http = MockMvcBuilders
            .standaloneSetup(new SkuController(sales), new SeckillActivityController(activities, mock(LegacyActivityList.class)))
            .setControllerAdvice(new GlobalExceptionHandler()).build();

    @BeforeEach
    void authenticate() {
        UserContext.set(1L, CommonConstant.ROLE_ADMIN);
    }

    @AfterEach
    void clearAuthentication() {
        UserContext.clear();
    }

    @ParameterizedTest
    @NullAndEmptySource
    @ValueSource(strings = {"商品 ", "Sku\t", "Sku\n", "Sku\034", "Sku\u0085", "Sku\u00a0", "Sku\u2007", "Sku\u202f", "Sku\u3000"})
    void jsonAndDirectWritesRejectNonWritableCodesBeforeSideEffects(String code) throws Exception {
        var registration = postJson(SKUS, registrationBody(code))
                .andExpect(status().isOk()).andExpect(jsonPath("$.code").value(ResultCode.PARAM_ERROR.getCode()))
                .andReturn();
        var activity = postJson(ACTIVITIES, activityBody(code))
                .andExpect(status().isOk()).andExpect(jsonPath("$.code").value(ResultCode.PARAM_ERROR.getCode()))
                .andReturn();
        assertInstanceOf(MethodArgumentNotValidException.class, registration.getResolvedException());
        assertInstanceOf(MethodArgumentNotValidException.class, activity.getResolvedException());

        assertParameterError(() -> sales.register(code, "Product", null, BigDecimal.TEN, 3));
        var dto = json.readValue(activityBody(code), SeckillActivityCreateDTO.class);
        assertParameterError(() -> activities.create(dto));
        var draft = new SeckillActivity();
        draft.setId(42L);
        draft.setProductCode(code);
        assertParameterError(() -> sales.allocate(draft));
        verify(rows).allocation(42L);
        verifyNoMoreInteractions(rows);
        verifyNoInteractions(activityRows, ids, admissions);
    }

    @Test
    void httpWritesKeepCaseChineseAndInternalSpacesAndCanAutomaticallyRegisterSku() throws Exception {
        String registered = "MiXeD 中文 001";
        postJson(SKUS, registrationBody(registered))
                .andExpect(status().isOk()).andExpect(jsonPath("$.code").value(ResultCode.SUCCESS.getCode()));
        verify(rows).register(new CatalogSku(registered, "Product", null, BigDecimal.TEN, 3, 3, true));

        String automatic = " 中文\tMiXeD\u00a0X";
        when(ids.nextId()).thenReturn(42L);
        when(rows.take(automatic, 3)).thenReturn(1);
        postJson(ACTIVITIES, activityBody(automatic))
                .andExpect(status().isOk()).andExpect(jsonPath("$.code").value(ResultCode.SUCCESS.getCode()));
        var created = ArgumentCaptor.forClass(SeckillActivity.class);
        verify(activityRows).insert(created.capture());
        assertEquals(automatic, created.getValue().getProductCode());
        verify(rows).register(new CatalogSku(automatic, "Product", null, BigDecimal.TEN, 3, 3, true));
        verify(rows).allocate(42L, automatic, 3, false);
    }

    @Test
    void keepsRegistrationLengthLimitAndUnicodeWhiteSpaceBoundary() throws Exception {
        String maximum = "A".repeat(63) + "\u200b";
        postJson(SKUS, registrationBody(maximum))
                .andExpect(status().isOk()).andExpect(jsonPath("$.code").value(ResultCode.SUCCESS.getCode()));
        verify(rows).register(new CatalogSku(maximum, "Product", null, BigDecimal.TEN, 3, 3, true));
        postJson(SKUS, registrationBody(maximum + "b"))
                .andExpect(status().isOk()).andExpect(jsonPath("$.code").value(ResultCode.PARAM_ERROR.getCode()));
        verify(rows).lock(maximum);
        verifyNoMoreInteractions(rows);
    }

    @Test
    void historicalQueriesAuditsCancellationAndPurchaseReplayUseRawCode() {
        String old = "Old 中文 ";
        var historical = new CatalogSku(old, "Product", null, BigDecimal.TEN, 5, 2, false);
        when(rows.find(old)).thenReturn(historical);
        when(rows.lock(old)).thenReturn(historical);
        when(rows.byRequest(7L, "replay")).thenReturn(new SkuInventoryMapper.Hold("old-order", old, 1, false));
        when(rows.byOrder(7L, "old-order")).thenReturn(new SkuInventoryMapper.Hold("old-order", old, 1, true));
        when(rows.reservedProduct(7L, "old-order")).thenReturn(old);
        when(rows.giveBack(old, 1)).thenReturn(1);

        assertEquals(old, sales.get(old).productCode());
        assertEquals("old-order", sales.buy(old, 1, "replay", 7L));
        sales.verifyLegacy(old, 5);
        sales.releasePurchase(7L, "old-order");
        verify(rows).verify(old, 5, 2);
        verify(rows).giveBack(old, 1);
    }

    private String registrationBody(String code) throws Exception {
        var input = new LinkedHashMap<String, Object>();
        input.put("productCode", code);
        input.put("productName", "Product");
        input.put("price", 10);
        input.put("totalStock", 3);
        return json.writeValueAsString(input);
    }

    private ResultActions postJson(String path, String body) throws Exception {
        return http.perform(post(path).contentType(APPLICATION_JSON).accept(APPLICATION_JSON).content(body));
    }

    private String activityBody(String code) throws Exception {
        var input = new LinkedHashMap<String, Object>();
        input.put("name", "Activity");
        input.put("productCode", code);
        input.put("productName", "Product");
        input.put("seckillPrice", 10);
        input.put("totalStock", 3);
        input.put("startTime", "2099-01-01 00:00:00");
        input.put("endTime", "2099-01-02 00:00:00");
        return json.writeValueAsString(input);
    }

    private static void assertParameterError(org.junit.jupiter.api.function.Executable action) {
        assertEquals(ResultCode.PARAM_ERROR.getCode(), assertThrows(BizException.class, action).getCode());
    }
}
