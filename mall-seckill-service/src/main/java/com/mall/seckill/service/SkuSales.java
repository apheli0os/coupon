package com.mall.seckill.service;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.mall.common.ResultCode;
import com.mall.common.exception.BizException;
import com.mall.common.message.SeckillOrderMessage;
import com.mall.common.trace.TraceIdSupport;
import com.mall.common.util.IdGenerator;
import com.mall.seckill.domain.entity.SeckillActivity;
import com.mall.seckill.domain.validation.ProductCode;
import com.mall.seckill.domain.vo.CatalogSku;
import com.mall.seckill.mapper.AdmissionMapper;
import com.mall.seckill.mapper.SkuInventoryMapper;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.Optional;
import java.util.regex.Pattern;

@Service
@RequiredArgsConstructor
public class SkuSales {
    private static final Pattern REQUEST_KEY = Pattern.compile("[a-zA-Z0-9._-]{1,64}");
    private final Cache<String, Optional<Long>> merchants = Caffeine.newBuilder()
            .maximumSize(10000).expireAfterWrite(Duration.ofMinutes(30)).build();
    private final SkuInventoryMapper skus;
    private final AdmissionMapper receipts;
    private final IdGenerator ids;
    private final ObjectMapper json;
    private final AdmissionBacklog backlog;

    public CatalogSku get(String code) {
        var sku = skus.find(code);
        if (sku == null) {
            throw new BizException(ResultCode.NOT_FOUND);
        }
        return sku;
    }

    public Long merchantId(String code) {
        return merchants.get(code, key -> Optional.ofNullable(get(key).merchantId())).orElse(null);
    }

    @Transactional
    public void register(String code, String name, Long merchantId, BigDecimal price, int total) {
        ProductCode.requireWritable(code);
        if (skus.lock(code) != null) {
            throw new BizException(ResultCode.PARAM_ERROR, "商品编码已注册");
        }
        skus.register(new CatalogSku(code, name, merchantId, price, total, total, true));
    }

    @Transactional
    public void verifyLegacy(String code, int total) {
        var sku = skus.lock(code);
        if (sku == null) {
            throw new BizException(ResultCode.NOT_FOUND);
        }
        int committed = sku.totalStock() - sku.available();
        if (total < committed || sku.verified() && total != sku.totalStock()) {
            throw new BizException(ResultCode.PARAM_ERROR, "盘点总量必须覆盖已售及未释放的配额，已核对的库存不可重置");
        }
        if (!sku.verified()) {
            skus.verify(code, total, total - committed);
        }
    }

    @Transactional
    public void allocate(SeckillActivity activity) {
        if (skus.allocation(activity.getId()) != null) {
            return;
        }
        String code = activity.getProductCode();
        ProductCode.requireWritable(code);
        var sku = skus.lock(code);
        if (sku == null) {
            int quantity = activity.getTotalStock();
            skus.register(new CatalogSku(code, activity.getProductName(), null,
                    activity.getOriginalPrice(), quantity, quantity, true));
        } else if (!sku.verified()) {
            throw AdmissionInventory.busy();
        }
        if (skus.take(code, activity.getTotalStock()) != 1) {
            throw new BizException(ResultCode.SECKILL_SOLD_OUT, "SKU 可分配库存不足");
        }
        skus.allocate(activity.getId(), code, activity.getTotalStock(), false);
    }

    @Transactional
    public void close(long id, int unused) {
        var allocation = skus.allocation(id);
        returnQuota(id, allocation, unused);
    }

    public void requireNativeAllocation(SeckillActivity activity) {
        var allocation = skus.allocation(activity.getId());
        if (allocation == null || allocation.legacyQuota() || allocation.closed()
                || allocation.quantity() != activity.getTotalStock() || !allocation.productCode().equals(activity.getProductCode())) {
            throw AdmissionInventory.busy();
        }
    }

    @Transactional
    public void closeSharded(long id, int unused) {
        var allocation = skus.allocation(id);
        if (allocation != null && !allocation.legacyQuota()) {
            returnQuota(id, allocation, unused);
        }
    }

    @Transactional
    public void closeUnpublished(long id) {
        var allocation = skus.allocation(id);
        if (allocation != null && !allocation.legacyQuota()) {
            returnQuota(id, allocation, allocation.quantity());
        }
    }

    private void returnQuota(long id, SkuInventoryMapper.Allocation allocation, int unused) {
        if (allocation != null && !allocation.closed()) {
            skus.close(id);
            skus.giveBack(allocation.productCode(), unused);
        }
    }

    public boolean returnAfterClose(long id) {
        return returnAfterClose(id, 1);
    }

    @Transactional
    public boolean returnCancelledAllocation(long id, long user, String order) {
        var allocation = skus.allocation(id);
        if (allocation == null || !allocation.closed() || allocation.legacyQuota()) {
            throw new IllegalStateException("Waiting for closed SKU allocation " + id);
        }
        Boolean active = receipts.owns(id, user, order);
        if (Boolean.FALSE.equals(active)) {
            return false;
        }
        if (active != null || skus.giveBack(allocation.productCode(), 1) != 1) {
            throw new IllegalStateException("Inconsistent SKU return for " + order);
        }
        receipts.recordClosedStockReturn(id, user, order);
        return true;
    }

    boolean returnAfterClose(long id, int quantity) {
        var allocation = skus.allocation(id);
        if (allocation == null || !allocation.closed()) {
            return false;
        }
        if (skus.giveBack(allocation.productCode(), quantity) != 1) {
            throw new IllegalStateException("Missing SKU for closed allocation " + id);
        }
        return true;
    }

    public void importLegacyAllocation(SeckillActivity activity) {
        if (skus.allocation(activity.getId()) != null) {
            return;
        }
        String code = activity.getProductCode();
        int quantity = activity.getTotalStock();
        if (skus.lock(code) == null) {
            skus.register(new CatalogSku(code, activity.getProductName(), null, activity.getOriginalPrice(), quantity, 0, false));
        } else {
            skus.quarantineLegacyQuota(code, quantity);
        }
        skus.allocate(activity.getId(), code, quantity, true);
    }

    @Transactional
    public String buy(String code, int quantity, String key, long user) {
        if (key == null || !REQUEST_KEY.matcher(key).matches() || quantity <= 0) {
            throw new BizException(ResultCode.PARAM_ERROR, "购买数量或 Idempotency-Key 无效");
        }
        var sku = skus.lock(code);
        if (sku == null) {
            throw new BizException(ResultCode.NOT_FOUND);
        }
        var previous = skus.byRequest(user, key);
        if (previous != null) {
            if (!sku.productCode().equals(previous.productCode()) || previous.quantity() != quantity) {
                throw new BizException(ResultCode.PARAM_ERROR, "同一请求标识不能更改商品或数量");
            }
            return previous.orderId();
        }
        backlog.requireCapacity();
        if (!sku.verified()) {
            throw AdmissionInventory.busy();
        }
        if (sku.price().multiply(BigDecimal.valueOf(quantity)).precision() > 12) {
            throw new BizException(ResultCode.PARAM_ERROR, "订单金额超出支持范围");
        }
        if (skus.take(code, quantity) != 1) {
            throw new BizException(ResultCode.SECKILL_SOLD_OUT);
        }
        var message = new SeckillOrderMessage();
        message.setOriginTraceId(TraceIdSupport.currentOrNew());
        message.setOrderId(ids.nextIdStr());
        message.setUserId(user);
        message.setProductCode(sku.productCode());
        message.setProductName(sku.productName());
        message.setMerchantId(sku.merchantId());
        message.setSeckillPrice(sku.price());
        message.setQuantity(quantity);
        message.setStockBucket(SeckillOrderMessage.ORDINARY_STOCK);
        message.setDurableAdmission(true);
        message.setCreateTime(LocalDateTime.now());
        try {
            receipts.accept(0, user, key, message.getOrderId(), json.writeValueAsString(message));
        } catch (JsonProcessingException error) {
            throw new IllegalStateException("Cannot encode ordinary purchase", error);
        }
        return message.getOrderId();
    }

    @Transactional
    public boolean releasePurchase(long user, String order) {
        var product = skus.reservedProduct(user, order);
        if (product == null || skus.lock(product) == null) {
            return false;
        }
        var hold = skus.byOrder(user, order);
        if (hold == null || !product.equals(hold.productCode())) {
            return false;
        }
        if (hold.active()) {
            if (skus.giveBack(hold.productCode(), hold.quantity()) != 1) {
                throw new IllegalStateException("Missing SKU for purchase " + order);
            }
            receipts.release(order);
        }
        return true;
    }
}
