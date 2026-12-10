package com.mall.seckill.controller;

import com.mall.common.R;
import com.mall.common.context.UserContext;
import com.mall.seckill.domain.validation.ProductCode;
import com.mall.seckill.service.SkuSales;
import jakarta.validation.Valid;
import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.Digits;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Positive;
import jakarta.validation.constraints.Size;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.math.BigDecimal;

@RestController
@RequestMapping("/api/seckill/skus")
@RequiredArgsConstructor
public class SkuController {
    public record Registration(
            @NotBlank @Size(max = 64) @Pattern(regexp = ProductCode.WRITE_PATTERN, message = ProductCode.WRITE_ERROR)
            String productCode, @NotBlank @Size(max = 128) String productName,
            @Positive Long merchantId, @NotNull @DecimalMin("0.01") @Digits(integer = 10, fraction = 2) BigDecimal price,
            @Min(1) int totalStock) { }
    public record Purchase(@Min(1) int quantity) { }
    public record StockAudit(@NotNull @Min(0) Integer totalStock) { }
    public record Product(String productCode, String productName, Long merchantId, BigDecimal price, int available) { }

    private final SkuSales skus;

    @PostMapping("/{code}/verify-stock")
    public R<Void> verifyLegacyStock(@PathVariable String code, @RequestBody @Valid StockAudit count) {
        UserContext.requireAdmin();
        skus.verifyLegacy(code, count.totalStock());
        return R.ok();
    }

    @PostMapping
    public R<Void> register(@RequestBody @Valid Registration registration) {
        UserContext.requireAdmin();
        skus.register(registration.productCode(), registration.productName(), registration.merchantId(),
                registration.price(), registration.totalStock());
        return R.ok();
    }

    @GetMapping("/{code}")
    public R<Product> detail(@PathVariable String code) {
        var item = skus.get(code);
        return R.ok(new Product(item.productCode(), item.productName(), item.merchantId(), item.price(),
                item.verified() ? item.available() : 0));
    }

    @PostMapping("/{code}/purchases")
    public R<String> purchase(@PathVariable String code, @RequestHeader("Idempotency-Key") String key,
            @RequestBody @Valid Purchase purchase) {
        return R.ok(skus.buy(code, purchase.quantity(), key, UserContext.getRequired()));
    }
}
