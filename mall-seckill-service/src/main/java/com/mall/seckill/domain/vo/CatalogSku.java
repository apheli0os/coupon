package com.mall.seckill.domain.vo;

import java.math.BigDecimal;

public record CatalogSku(String productCode, String productName, Long merchantId, BigDecimal price,
                         int totalStock, int available, boolean verified) { }
