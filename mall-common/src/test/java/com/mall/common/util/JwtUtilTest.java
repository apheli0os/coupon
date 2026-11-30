package com.mall.common.util;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class JwtUtilTest {

    @Test
    void onlyExplicitLocalProfilesMayUseTheSharedDemoKey() {
        String demo = "mall-coupon-platform-default-secret-key-2026";
        var environment = new org.springframework.mock.env.MockEnvironment();
        for (String profiles : java.util.List.of("", "ha", "prod", "local,prod", "sharding", "dev,ha")) {
            environment.setActiveProfiles(profiles.isEmpty() ? new String[0] : profiles.split(","));
            for (String unusable : java.util.List.of("", " ", demo, "please-replace-with-k8s-secret-in-production")) {
                assertThrows(IllegalStateException.class, () -> new JwtUtil(unusable, 3600, environment));
            }
            assertThrows(io.jsonwebtoken.security.WeakKeyException.class, () -> new JwtUtil("short", 3600, environment));
            JwtUtil privateKey = new JwtUtil(java.util.UUID.randomUUID().toString(), 3600, environment);
            assertEquals(8L, privateKey.parseUserId(privateKey.generateToken(8L, "operator")));
        }
        for (String profile : java.util.List.of("local", "dev")) {
            environment.setActiveProfiles(profile);
            JwtUtil local = new JwtUtil("", 3600, environment);
            assertEquals(8L, new JwtUtil(demo, 3600).parseUserId(local.generateToken(8L, "demo")));
        }
    }

    private final JwtUtil jwt = new JwtUtil(
            "test-secret-key-must-be-at-least-32-bytes-long-2026", 3600);

    @Test
    void generateAndParse_shouldReturnSameUserIdAndUniqueJti() {
        String token1 = jwt.generateToken(12345L, "alice");
        String token2 = jwt.generateToken(12345L, "alice");
        assertEquals(12345L, jwt.parseUserId(token1));
        assertNotNull(jwt.parseJti(token1));
        assertNotEquals(jwt.parseJti(token1), jwt.parseJti(token2));
        assertNull(jwt.parseJti("invalid"));
    }

    @Test
    void parseWithBearerPrefix_shouldStripPrefix() {
        String token = jwt.generateToken(999L, "bob");
        assertEquals(999L, jwt.parseUserId(JwtUtil.PREFIX + token));
    }

    @Test
    void parseInvalidOrBlank_shouldReturnNull() {
        assertNull(jwt.parseUserId(null));
        assertNull(jwt.parseUserId(""));
        assertNull(jwt.parseUserId("not.a.valid.jwt"));
        assertNull(jwt.parseUserId("Bearer garbage"));
    }
}
