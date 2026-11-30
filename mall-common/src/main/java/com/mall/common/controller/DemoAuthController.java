package com.mall.common.controller;

import com.mall.common.R;
import com.mall.common.config.ExplicitDemoProfile;
import com.mall.common.ResultCode;
import com.mall.common.exception.BizException;
import com.mall.common.constants.CommonConstant;
import com.mall.common.util.JwtUtil;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Conditional;
import org.springframework.http.CacheControl;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RestController;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;

/**
 * 演示用登录接口：仅在 dev / local profile 下启用，防止生产环境暴露免密签发任意 userId Token 的漏洞。
 * 生产环境应替换为真实的账号密码/短信/网关鉴权。
 */
@Conditional(ExplicitDemoProfile.class)
@RestController
@RequestMapping("/api/auth")
public class DemoAuthController {

    private final JwtUtil jwtUtil;
    private final String adminKey;

    public DemoAuthController(JwtUtil jwtUtil, @Value("${mall.demo.admin-key:${MALL_DEMO_ADMIN_KEY:}}") String adminKey) {
        this.jwtUtil = jwtUtil;
        this.adminKey = adminKey;
    }

    @GetMapping("/token")
    public ResponseEntity<R<String>> token(@RequestParam(defaultValue = "1001") Long userId,
                           @RequestParam(defaultValue = CommonConstant.ROLE_USER) String role,
                           @RequestHeader(value = "X-Demo-Admin-Key", required = false) String supplied) {
        if (userId <= 0) {
            throw new BizException(ResultCode.PARAM_ERROR);
        }
        if (!CommonConstant.ROLE_USER.equalsIgnoreCase(role)
                && !(CommonConstant.ROLE_ADMIN.equalsIgnoreCase(role) && validAdminKey(supplied))) {
            throw new BizException(ResultCode.FORBIDDEN, "演示身份凭据无效");
        }
        return ResponseEntity.ok().cacheControl(CacheControl.noStore())
                .body(R.ok(jwtUtil.generateToken(userId, "demo-user-" + userId, role)));
    }

    private boolean validAdminKey(String supplied) {
        return adminKey != null && !adminKey.isBlank() && supplied != null
                && MessageDigest.isEqual(adminKey.getBytes(StandardCharsets.UTF_8), supplied.getBytes(StandardCharsets.UTF_8));
    }
}
