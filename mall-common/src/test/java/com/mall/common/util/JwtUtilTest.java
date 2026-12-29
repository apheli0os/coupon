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

    @Test
    void parsedClaimsUseLibraryConversionsAndRejectDuplicateNames() {
        String secret = java.util.UUID.randomUUID().toString();
        var util = new JwtUtil(secret, 3600);
        var key = io.jsonwebtoken.security.Keys.hmacShaKeyFor(secret.getBytes(java.nio.charset.StandardCharsets.UTF_8));
        var standard = io.jsonwebtoken.Jwts.parser().verifyWith(key).build();
        String token = util.generateToken(5_000_000_000L, "buyer");
        var expected = standard.parseSignedClaims(token).getPayload();
        var actual = util.parseClaims(token);
        assertEquals(expected, actual);
        assertEquals(expected.getIssuedAt(), actual.getIssuedAt());
        assertThrows(io.jsonwebtoken.RequiredTypeException.class, () -> expected.get("userId", Integer.class));
        assertThrows(io.jsonwebtoken.RequiredTypeException.class, () -> actual.get("userId", Integer.class));
        long now = System.currentTimeMillis() / 1000;
        String payload = "{\"sub\":\"2\",\"userId\":1,\"userId\":2,\"iat\":" + now
                + ",\"exp\":" + (now + 600) + ",\"jti\":\"test\"}";
        String duplicate = io.jsonwebtoken.Jwts.builder().content(payload).signWith(key).compact();
        assertThrows(io.jsonwebtoken.JwtException.class, () -> standard.parseSignedClaims(duplicate));
        assertNull(util.parseClaims(duplicate));
    }

    @Test
    void fastPathMatchesJjwtAcrossAlgorithmsClaimsAndRejections() {
        for (String secret : java.util.List.of(
                "0123456789abcdef0123456789abcdef",
                "0123456789abcdef0123456789abcdef0123456789abcdef",
                "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef")) {
            JwtUtil util = new JwtUtil(secret, 3600);
            String token = util.merchantToken(778899L, "merchant|品牌");
            io.jsonwebtoken.Claims claims = util.parseClaims(JwtUtil.PREFIX + token);
            assertNotNull(claims);
            assertEquals("778899", claims.getSubject());
            assertEquals(778899L, util.parseUserId(token));
            assertEquals("MERCHANT", util.parseRole(token));
            assertEquals("merchant|品牌", claims.get("merchantBinding", String.class));
            assertNotNull(claims.getId());
            assertNotNull(claims.getExpiration());
            assertNotNull(claims.getIssuedAt());

            int lastDot = token.lastIndexOf('.');
            char flipped = token.charAt(lastDot + 1) == 'A' ? 'B' : 'A';
            String tampered = token.substring(0, lastDot + 1) + flipped + token.substring(lastDot + 2);
            assertNull(util.parseClaims(tampered));

            JwtUtil other = new JwtUtil(secret.substring(1) + "X", 3600);
            assertNull(other.parseClaims(token));

            javax.crypto.SecretKey key = io.jsonwebtoken.security.Keys.hmacShaKeyFor(
                    secret.getBytes(java.nio.charset.StandardCharsets.UTF_8));
            String expired = io.jsonwebtoken.Jwts.builder()
                    .id("exp-id")
                    .subject("1")
                    .claim("userId", 1L)
                    .expiration(new java.util.Date(System.currentTimeMillis() - 5000L))
                    .signWith(key)
                    .compact();
            assertNull(util.parseClaims(expired));

            String premature = io.jsonwebtoken.Jwts.builder()
                    .id("nbf-id")
                    .subject("1")
                    .claim("userId", 1L)
                    .notBefore(new java.util.Date(System.currentTimeMillis() + 60_000L))
                    .expiration(new java.util.Date(System.currentTimeMillis() + 120_000L))
                    .signWith(key)
                    .compact();
            assertNull(util.parseClaims(premature));

            String customHeader = io.jsonwebtoken.Jwts.builder()
                    .header().add("typ", "JWT").and()
                    .id("hdr-id")
                    .subject("42")
                    .claim("userId", 42L)
                    .claim("nested", java.util.Map.of("k", "v"))
                    .expiration(new java.util.Date(System.currentTimeMillis() + 60_000L))
                    .signWith(key)
                    .compact();
            io.jsonwebtoken.Claims fallbackClaims = util.parseClaims(customHeader);
            assertNotNull(fallbackClaims);
            assertEquals("hdr-id", fallbackClaims.getId());
            assertEquals(42L, util.parseUserId(customHeader));
        }
    }
}
