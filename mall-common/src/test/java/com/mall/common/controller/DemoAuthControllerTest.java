package com.mall.common.controller;

import com.mall.common.exception.BizException;
import com.mall.common.util.JwtUtil;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class DemoAuthControllerTest {
    @Test
    void mixedProductionProfileCannotEnableTheDemoIssuer() {
        for (String profiles : java.util.List.of("local", "dev", "", "prod", "dev,ha")) {
            try (var context = new org.springframework.context.annotation.AnnotationConfigApplicationContext()) {
                context.getEnvironment().setActiveProfiles(profiles.isEmpty() ? new String[0] : profiles.split(","));
                context.registerBean(JwtUtil.class, () -> new JwtUtil(java.util.UUID.randomUUID().toString(), 3600));
                context.register(DemoAuthController.class);
                context.refresh();
                boolean local = profiles.equals("local") || profiles.equals("dev");
                assertEquals(local, !context.getBeansOfType(DemoAuthController.class).isEmpty());
            }
        }
    }

    @Test
    void identityParameterCannotIssuePrivilegedTokens() {
        JwtUtil jwt = new JwtUtil("issuer-test-with-independent-signing-key-32-bytes", 1800);
        var controller = new DemoAuthController(jwt, "admin-test-key");
        assertThrows(BizException.class, () -> controller.token(123L, "ADMIN", null));
        assertThrows(BizException.class, () -> controller.token(123L, "MERCHANT", "admin-test-key"));
        assertThrows(BizException.class, () -> new DemoAuthController(jwt, "").token(123L, "ADMIN", ""));
        var admin = controller.token(123L, "ADMIN", "admin-test-key");
        assertEquals("no-store", admin.getHeaders().getCacheControl());
        assertEquals("ADMIN", jwt.parseRole(admin.getBody().getData()));
        assertEquals("USER", jwt.parseRole(controller.token(123L, "USER", null).getBody().getData()));
    }
}
