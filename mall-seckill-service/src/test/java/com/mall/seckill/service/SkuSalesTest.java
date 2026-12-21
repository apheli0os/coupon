package com.mall.seckill.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.mall.common.exception.BizException;
import com.mall.common.util.IdGenerator;
import com.mall.seckill.domain.entity.SeckillActivity;
import com.mall.seckill.mapper.AdmissionMapper;
import com.mall.seckill.mapper.SkuInventoryMapper;
import com.mall.seckill.domain.vo.CatalogSku;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class SkuSalesTest {
    private final SkuInventoryMapper rows = mock(SkuInventoryMapper.class);
    private final AdmissionMapper admissions = mock(AdmissionMapper.class);
    private final IdGenerator ids = mock(IdGenerator.class);
    private final SkuSales shop = new SkuSales(rows, admissions, ids, new ObjectMapper().findAndRegisterModules(), mock(AdmissionBacklog.class));
    private final CatalogSku sku = new CatalogSku("S","Product",7L,BigDecimal.TEN,10,10,true);

    @Test
    void merchantLookupsCacheBothRegisteredAndMerchantlessSkus() {
        when(rows.find("S")).thenReturn(sku);
        when(rows.find("U")).thenReturn(new CatalogSku("U", "Merchantless", null, BigDecimal.ONE, 1, 1, true));

        assertEquals(7L, shop.merchantId("S"));
        assertEquals(7L, shop.merchantId("S"));
        assertNull(shop.merchantId("U"));
        assertNull(shop.merchantId("U"));
        verify(rows).find("S");
        verify(rows).find("U");
    }

    @Test
    void ordinaryPurchaseChecksPayloadAndReturnsSameReceiptAfterRelease() {
        when(rows.lock("S")).thenReturn(sku);
        when(rows.take("S",2)).thenReturn(1);
        when(ids.nextIdStr()).thenReturn("order");
        when(rows.byRequest(11,"key")).thenReturn(null, new SkuInventoryMapper.Hold("order","S",2,false));
        assertEquals("order",shop.buy("S",2,"key",11));
        assertEquals("order",shop.buy("S",2,"key",11));
        assertThrows(BizException.class, () -> shop.buy("S",3,"key",11));
        verify(admissions).accept(eq(0L),eq(11L),eq("key"),eq("order"),contains("\"merchantId\":7"));
        when(rows.reservedProduct(11,"order")).thenReturn("S");
        when(rows.giveBack("S",2)).thenReturn(1);
        when(rows.byOrder(11,"order")).thenReturn(new SkuInventoryMapper.Hold("order","S",2,true),
                new SkuInventoryMapper.Hold("order","S",2,false));
        assertTrue(shop.releasePurchase(11,"order"));
        assertTrue(shop.releasePurchase(11,"order"));
        assertFalse(shop.releasePurchase(12,"order"));
        verify(rows).giveBack("S",2);
        verify(admissions).release("order");
    }

    @Test
    void allocationsReserveAndReturnOnlyUnspentUnits() {
        var activity = new SeckillActivity();
        activity.setId(1L);
        activity.setProductCode("S");
        activity.setProductName("Product");
        activity.setOriginalPrice(BigDecimal.TEN);
        activity.setTotalStock(4);
        when(rows.lock("S")).thenReturn(sku);
        when(rows.take("S",4)).thenReturn(1, 0);
        shop.allocate(activity);
        verify(rows).allocate(1,"S",4,false);
        assertThrows(BizException.class, () -> shop.allocate(activity));
        when(rows.allocation(1)).thenReturn(new SkuInventoryMapper.Allocation("S",4,false,false),
                new SkuInventoryMapper.Allocation("S",4,true,false));
        shop.close(1,3);
        shop.close(1,3);
        when(rows.giveBack("S",1)).thenReturn(1);
        shop.returnAfterClose(1);
        verify(rows).giveBack("S",3);
        verify(rows).giveBack("S",1);
    }

    @Test
    void cancelledAllocationReturnsOnceAndWaitsForClosedQuota() {
        when(rows.allocation(11)).thenReturn(new SkuInventoryMapper.Allocation("S", 3, false, false),
                new SkuInventoryMapper.Allocation("S", 3, true, true),
                new SkuInventoryMapper.Allocation("S", 3, true, false));
        assertThrows(IllegalStateException.class, () -> shop.returnCancelledAllocation(11, 9, "o"));
        assertThrows(IllegalStateException.class, () -> shop.returnCancelledAllocation(11, 9, "o"));
        when(admissions.owns(11, 9, "o")).thenReturn(null, false);
        when(rows.giveBack("S", 1)).thenReturn(1);
        assertTrue(shop.returnCancelledAllocation(11, 9, "o"));
        assertFalse(shop.returnCancelledAllocation(11, 9, "o"));
        verify(rows).giveBack("S", 1);
        verify(admissions).recordClosedStockReturn(11, 9, "o");
    }

    @Test
    void missingSkuAndActiveReceiptCannotBeReturned() {
        when(rows.allocation(11)).thenReturn(new SkuInventoryMapper.Allocation("S", 3, true, false));
        when(admissions.owns(11, 9, "o")).thenReturn(true, (Boolean) null);
        assertThrows(IllegalStateException.class, () -> shop.returnCancelledAllocation(11, 9, "o"));
        assertThrows(IllegalStateException.class, () -> shop.returnCancelledAllocation(11, 9, "o"));
        verify(rows).giveBack("S", 1);
        verify(admissions, never()).recordClosedStockReturn(11, 9, "o");
    }

    @Test
    void shardedCloseKeepsLegacyQuotaQuarantined() {
        when(rows.allocation(11)).thenReturn(new SkuInventoryMapper.Allocation("S",3,false,true));

        shop.closeSharded(11, 2);

        verify(rows, never()).close(11);
        verify(rows, never()).giveBack("S", 2);
    }

    @Test
    void expiredUnpublishedQuotaRequiresProofOfANativeDraftAllocation() {
        var campaign = new SeckillActivity();
        campaign.setId(11L);
        campaign.setProductCode("S");
        campaign.setTotalStock(3);
        when(rows.allocation(11)).thenReturn(new SkuInventoryMapper.Allocation("S",3,false,true));
        assertThrows(BizException.class, () -> shop.requireNativeAllocation(campaign));
        shop.closeUnpublished(11);
        verify(rows,never()).close(11);
        when(rows.allocation(12)).thenReturn(new SkuInventoryMapper.Allocation("S",3,false,false),
                new SkuInventoryMapper.Allocation("S",3,true,false));
        shop.closeUnpublished(12);
        shop.closeUnpublished(12);
        verify(rows).close(12);
        verify(rows).giveBack("S",3);
        when(rows.allocation(13)).thenReturn(new SkuInventoryMapper.Allocation("S",3,false,false));
        campaign.setId(13L);
        shop.requireNativeAllocation(campaign);
        campaign.setTotalStock(4);
        assertThrows(BizException.class, () -> shop.requireNativeAllocation(campaign));
    }

    @Test
    void validatesCatalogAndOrderLimitsBeforeRecordingAnything() {
        assertThrows(BizException.class, () -> shop.get("missing"));
        assertThrows(BizException.class, () -> shop.buy("S",1,"",11));
        assertThrows(BizException.class, () -> shop.buy("S",0,"key",11));
        assertThrows(BizException.class, () -> shop.buy("S",1,"key",11));
        shop.register("S","Product",7L,BigDecimal.TEN,10);
        verify(rows).register(sku);
        when(rows.lock("S")).thenReturn(sku);
        assertThrows(BizException.class, () -> shop.register("S","Product",7L,BigDecimal.TEN,10));
        assertThrows(BizException.class, () -> shop.buy("S",11,"key",11));
        verify(ids, never()).nextIdStr();
        when(rows.find("S")).thenReturn(sku);
        assertEquals(sku, shop.get("S"));
    }

    @Test
    void provisionalHistoricalQuotasDoNotGrantOrdinaryOrCampaignPurchases() {
        var old = new CatalogSku("S","Product",null,BigDecimal.TEN,20,3,false);
        when(rows.lock("S")).thenReturn(old);
        assertThrows(BizException.class, () -> shop.buy("S",1,"key",11));
        assertThrows(BizException.class, () -> shop.verifyLegacy("S",16));
        shop.verifyLegacy("S",18);
        verify(rows).verify("S",18,1);
    }
}
