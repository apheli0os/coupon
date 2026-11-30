package com.mall.coupon.controller;

import com.mall.common.R;
import com.mall.common.config.ExplicitDemoProfile;
import com.mall.common.util.JwtUtil;
import com.mall.coupon.service.CouponMerchantAccess;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;
import jakarta.validation.constraints.Size;
import lombok.RequiredArgsConstructor;
import org.springframework.context.annotation.Conditional;
import org.springframework.http.CacheControl;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;

@Conditional(ExplicitDemoProfile.class)
@RestController
@RequiredArgsConstructor
public class DemoMerchantLoginController {
    private final CouponMerchantAccess merchants;
    private final JwtUtil jwt;

    @PostMapping("/api/auth/merchant-token")
    public ResponseEntity<R<String>> token(@Valid @RequestBody Credentials body) {
        String binding = merchants.authenticate(body.userId(), body.secret());
        return ResponseEntity.ok().cacheControl(CacheControl.noStore()).body(R.ok(jwt.merchantToken(body.userId(), binding)));
    }

    public record Credentials(@Positive long userId, @NotNull @Size(min = 43, max = 43) String secret) { }
}
