package com.mall.common.interceptor;

import com.mall.common.ResultCode;
import com.mall.common.config.InternalServiceKey;
import com.mall.common.constants.CommonConstant;
import com.mall.common.constants.RedisKey;
import com.mall.common.context.UserContext;
import com.mall.common.exception.BizException;
import com.mall.common.util.JwtUtil;
import com.mall.common.util.IssuerScriptJar;
import com.mall.common.util.LuaScriptExecutor;
import io.jsonwebtoken.Jwts;
import io.jsonwebtoken.security.Keys;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentMatchers;
import org.redisson.api.RedissonClient;
import org.redisson.config.Config;
import org.redisson.spring.data.connection.RedissonConnectionFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.mock.env.MockEnvironment;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.web.servlet.HandlerMapping;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.Base64;
import java.util.Date;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class UserContextInterceptorTest {

    private final JwtUtil jwtUtil = new JwtUtil("mall-coupon-platform-test-secret-key-2026", 3600L);
    private final InternalServiceKey internalKey = new InternalServiceKey("service-test-key", new MockEnvironment());
    private final UserContextInterceptor interceptor =
            new UserContextInterceptor(jwtUtil, internalKey, null);

    @Test
    void asyncDispatchReleasesTheRequestThreadsIdentityAndMerchantBinding() {
        UserContext.set(19L, "ADMIN", "binding");
        interceptor.afterConcurrentHandlingStarted(new MockHttpServletRequest(), new MockHttpServletResponse(), new Object());
        assertNull(UserContext.get());
        assertNull(UserContext.merchantBinding());
        assertFalse(UserContext.isAdmin());
    }

    @AfterEach
    void tearDown() {
        UserContext.clear();
    }

    @Test
    void preHandle_shouldRejectInternalPathsWithoutValidInternalKey() {
        for (String uri : List.of(
                "/api/coupon/internal/settlement/unlock",
                "/api/coupon/internal;bypass=1/settlement/unlock",
                "/api/coupon/\u0130nternal/settlement/unlock",
                "/api/orders/%69nternal/ORD-1/apply-coupon")) {
            MockHttpServletRequest request = new MockHttpServletRequest("POST", uri);
            request.addHeader(CommonConstant.INTERNAL_AUTH_HEADER, "wrong-key");
            MockHttpServletResponse response = new MockHttpServletResponse();

            BizException ex = assertThrows(BizException.class,
                    () -> interceptor.preHandle(request, response, new Object()));
            assertEquals(ResultCode.FORBIDDEN.getCode(), ex.getCode());
        }
    }

    @Test
    void preHandle_shouldAllowInternalPathWithMatchingInternalKey() {
        MockHttpServletRequest request = new MockHttpServletRequest(
                "POST", "/api/coupon/internal/settlement/lock");
        request.addHeader(CommonConstant.INTERNAL_AUTH_HEADER, internalKey.value());
        MockHttpServletResponse response = new MockHttpServletResponse();

        assertTrue(interceptor.preHandle(request, response, new Object()));
        assertNull(UserContext.get());
    }

    @Test
    void preHandle_shouldPopulateUserContextOnPublicPath() {
        String token = jwtUtil.generateToken(2002L, "alice", "ADMIN");
        MockHttpServletRequest request = new MockHttpServletRequest("POST", "/api/coupon/quote");
        request.addHeader(JwtUtil.HEADER, JwtUtil.PREFIX + token);
        MockHttpServletResponse response = new MockHttpServletResponse();

        assertTrue(interceptor.preHandle(request, response, new Object()));
        assertEquals(2002L, UserContext.get());
        assertTrue(UserContext.isAdmin());
    }

    @Test
    void preHandle_shouldIgnoreSpoofedIdentityHeadersWithoutJwt() {
        UserContext.set(9999L, "ADMIN");
        MockHttpServletRequest request = new MockHttpServletRequest("GET", "/api/orders/admin");
        request.addHeader(CommonConstant.USER_ID_HEADER, "1001");
        request.addHeader(CommonConstant.USER_ROLE_HEADER, "ADMIN");
        MockHttpServletResponse response = new MockHttpServletResponse();

        assertTrue(interceptor.preHandle(request, response, new Object()));
        assertNull(UserContext.get());
        assertFalse(UserContext.isAdmin());
        BizException ex = assertThrows(BizException.class, UserContext::getRequired);
        assertEquals(ResultCode.UNAUTHORIZED.getCode(), ex.getCode());
    }

    @Test
    void preHandle_shouldTreatNonNumericJwtUserIdAsUnauthenticated() {
        String badClaimToken = Jwts.builder()
                .subject("abc")
                .claim("userId", "not-a-number")
                .claim("role", "ADMIN")
                .issuedAt(new Date())
                .expiration(new Date(System.currentTimeMillis() + 60_000L))
                .signWith(Keys.hmacShaKeyFor(
                        "mall-coupon-platform-test-secret-key-2026".getBytes(StandardCharsets.UTF_8)))
                .compact();
        MockHttpServletRequest request = new MockHttpServletRequest("GET", "/api/orders");
        request.addHeader(JwtUtil.HEADER, JwtUtil.PREFIX + badClaimToken);

        assertTrue(interceptor.preHandle(request, new MockHttpServletResponse(), new Object()));
        assertNull(UserContext.get());
    }

    @Test
    void onlyTheClaimPostUsesTheConfiguredStandaloneRedisCohort() {
        ObjectProvider<StringRedisTemplate> provider = mock();
        StringRedisTemplate redis = mock();
        when(provider.getIfAvailable()).thenReturn(redis);
        when(provider.getObject()).thenReturn(redis);
        when(redis.getConnectionFactory()).thenReturn(mock(RedissonConnectionFactory.class));
        ObjectProvider<RedissonClient> clients = mock();
        RedissonClient client = mock();
        when(clients.getIfUnique()).thenReturn(client);
        Config config = new Config();
        config.useSingleServer();
        when(client.getConfig()).thenReturn(config);
        var interceptor = new UserContextInterceptor(jwtUtil, internalKey, provider);
        var meters = new SimpleMeterRegistry();
        try {
            interceptor.configureClaimChecks(1000, meters, clients, mock());
            var req = new MockHttpServletRequest("POST", "/api/coupon/claim/1/requests");
            req.setAttribute(HandlerMapping.BEST_MATCHING_PATTERN_ATTRIBUTE, "/api/coupon/claim/{templateId}/requests");
            var token = jwtUtil.generateToken(19L, "alice");
            String key = RedisKey.jwtBlacklist(jwtUtil.parseJti(token));
            req.addHeader(JwtUtil.HEADER, JwtUtil.PREFIX + token);
            when(redis.hasKey(key)).thenReturn(false).thenReturn(true).thenReturn(null).thenReturn(false);
            assertTrue(interceptor.preHandle(req, new MockHttpServletResponse(), this));
            assertEquals(19L, UserContext.get());
            var response = new MockHttpServletResponse();
            assertThrows(BizException.class, () -> interceptor.preHandle(req, response, this));
            assertEquals(401, response.getStatus());
            assertNull(UserContext.get());
            assertEquals(ResultCode.SYSTEM_ERROR.getCode(), assertThrows(BizException.class,
                    () -> interceptor.preHandle(req, new MockHttpServletResponse(), this)).getCode());
            assertNull(UserContext.get());
            req.setMethod("GET");
            assertTrue(interceptor.preHandle(req, new MockHttpServletResponse(), this));
            assertEquals(1000, meters.get("mall.auth.claim.wait.us").gauge().value());
            assertEquals(3, meters.get("mall.auth.claim.verify").timer().count());
            assertEquals(3, meters.get("mall.auth.claim.revocation").timer().count());
        } finally {
            meters.close();
        }
        var fallback = new SimpleMeterRegistry();
        try {
            var cluster = new Config();
            cluster.useClusterServers();
            when(client.getConfig()).thenReturn(cluster);
            interceptor.configureClaimChecks(1000, fallback, clients, mock());
            assertEquals(0, fallback.get("mall.auth.claim.wait.us").gauge().value());
        } finally {
            fallback.close();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    @SuppressWarnings("rawtypes")
    void claimChecksShareOnlyTheExecutorBoundToTheCurrentRedis(boolean sameSource, @TempDir Path directory) throws Exception {
        StringRedisTemplate redis = mock();
        StringRedisTemplate other = mock();
        ObjectProvider<StringRedisTemplate> templates = mock();
        ObjectProvider<RedissonClient> clients = mock();
        ObjectProvider<LuaScriptExecutor> scripts = mock();
        RedissonClient client = mock();
        Config config = new Config();
        config.useSingleServer();
        when(client.getConfig()).thenReturn(config);
        when(clients.getIfUnique()).thenReturn(client);
        when(templates.getObject()).thenReturn(redis);
        when(redis.getConnectionFactory()).thenReturn(mock(RedissonConnectionFactory.class));
        var keys = List.of("active", "revoked");
        when(redis.execute(ArgumentMatchers.<RedisScript<List>>any(), eq(keys), any(Object[].class)))
                .thenReturn(List.of("0", "1"), List.of("1", "1"));
        var registry = new SimpleMeterRegistry();
        try (var jar = new IssuerScriptJar(directory)) {
            when(scripts.getIfUnique()).thenReturn(jar.executor(sameSource ? redis : other, registry));
            var guarded = new UserContextInterceptor(jwtUtil, internalKey, templates);
            guarded.configureClaimChecks(1000, registry, clients, scripts);
            var checks = assertInstanceOf(ClaimRevocationChecks.class, ReflectionTestUtils.getField(guarded, "claimChecks"));
            assertEquals(List.of(false, true), checks.lookup(keys));
            assertEquals(List.of(true, true), checks.lookup(keys));
            assertEquals(sameSource ? 1 : 0, jar.reads(IssuerScriptJar.REVOCATION));
            verifyNoInteractions(other);
        } finally {
            registry.close();
        }
    }

    @Test
    void preHandle_shouldEnforceRedisBlacklistAndFailClosedOnRedisError() {
        StringRedisTemplate redis = mock(StringRedisTemplate.class);
        ObjectProvider<StringRedisTemplate> provider = mock();
        when(provider.getIfAvailable()).thenReturn(redis);
        UserContextInterceptor guarded = new UserContextInterceptor(
                jwtUtil, internalKey, provider);

        String token = jwtUtil.generateToken(3001L, "bob", "USER");
        String jti = jwtUtil.parseJti(token);
        when(redis.hasKey(RedisKey.jwtBlacklist(jti))).thenReturn(true);

        MockHttpServletRequest revokedReq = new MockHttpServletRequest("GET", "/api/coupon/my");
        revokedReq.addHeader(JwtUtil.HEADER, JwtUtil.PREFIX + token);
        var revokedResponse = new MockHttpServletResponse();
        BizException revokedEx = assertThrows(BizException.class,
                () -> guarded.preHandle(revokedReq, revokedResponse, new Object()));
        assertEquals(ResultCode.UNAUTHORIZED.getCode(), revokedEx.getCode());
        assertEquals(401, revokedResponse.getStatus());

        when(redis.hasKey(RedisKey.jwtBlacklist(jti))).thenThrow(new RuntimeException("redis down"));
        BizException redisDownEx = assertThrows(BizException.class,
                () -> guarded.preHandle(revokedReq, new MockHttpServletResponse(), new Object()));
        assertEquals(ResultCode.SYSTEM_ERROR.getCode(), redisDownEx.getCode());

        String noJtiToken = Jwts.builder()
                .subject("3002")
                .claim("userId", 3002L)
                .claim("role", "USER")
                .issuedAt(new Date())
                .expiration(new Date(System.currentTimeMillis() + 60_000L))
                .signWith(Keys.hmacShaKeyFor(
                        "mall-coupon-platform-test-secret-key-2026".getBytes(StandardCharsets.UTF_8)))
                .compact();
        MockHttpServletRequest noJtiReq = new MockHttpServletRequest("GET", "/api/coupon/my");
        noJtiReq.addHeader(JwtUtil.HEADER, JwtUtil.PREFIX + noJtiToken);
        BizException noJtiEx = assertThrows(BizException.class,
                () -> guarded.preHandle(noJtiReq, new MockHttpServletResponse(), new Object()));
        assertEquals(ResultCode.UNAUTHORIZED.getCode(), noJtiEx.getCode());
    }

    @Test
    void validAttestationSuppliesMerchantIdentityWithoutParsingJwtOrCallingRedis() throws Exception {
        JwtUtil parser = mock();
        StringRedisTemplate redis = mock();
        ObjectProvider<StringRedisTemplate> provider = mock();
        when(provider.getIfAvailable()).thenReturn(redis);
        var guarded = new UserContextInterceptor(parser, internalKey, provider);
        long now = System.currentTimeMillis();
        var request = attestedRequest("/api/seckill/42/buy", attestation(derivedKey(internalKey.value()), now, now / 1000 + 60));
        request.addHeader(JwtUtil.HEADER, "Bearer invalid-token");

        assertTrue(guarded.preHandle(request, new MockHttpServletResponse(), new Object()));
        assertEquals(42L, UserContext.get());
        assertEquals("MERCHANT", UserContext.getRole());
        assertEquals("merchant|品牌", UserContext.merchantBinding());
        verifyNoInteractions(parser, provider, redis);
        guarded.afterCompletion(request, new MockHttpServletResponse(), new Object(), null);
        assertNull(UserContext.get());
        assertNull(UserContext.merchantBinding());
    }

    @Test
    void rejectsInvalidAttestationEvenWithAnOtherwiseValidJwt() throws Exception {
        long now = System.currentTimeMillis();
        long expiry = now / 1000 + 60;
        byte[] key = derivedKey(internalKey.value());
        String valid = attestation(key, now, expiry);
        int signature = valid.lastIndexOf('.') + 1;
        String tampered = valid.substring(0, signature) + (valid.charAt(signature) == 'A' ? 'B' : 'A')
                + valid.substring(signature + 1);
        for (String header : List.of("", " ", "malformed", tampered, attestation(key, now - 6_000, expiry),
                attestation(key, now + 6_000, expiry), attestation(key, Long.MIN_VALUE, expiry),
                attestation(key, now, now / 1000), attestation(derivedKey("other-key"), now, expiry),
                attestation(internalKey.value().getBytes(StandardCharsets.UTF_8), now, expiry))) {
            var request = attestedRequest("/api/seckill/42/buy", header);
            request.addHeader(JwtUtil.HEADER, JwtUtil.PREFIX + jwtUtil.generateToken(42L, "valid"));
            assertRejected(interceptor, request, ResultCode.UNAUTHORIZED);
        }
        var duplicate = attestedRequest("/api/seckill/42/buy", valid);
        duplicate.addHeader("X-Gateway-Auth", "second-header");
        assertRejected(interceptor, duplicate, ResultCode.UNAUTHORIZED);
    }

    @Test
    void validAttestationCannotAuthorizeInternalEndpoints() throws Exception {
        long now = System.currentTimeMillis();
        var request = attestedRequest("/api/seckill/internal/cancel",
                attestation(derivedKey(internalKey.value()), now, now / 1000 + 60));
        assertRejected(interceptor, request, ResultCode.FORBIDDEN);
    }

    @Test
    void explicitDemoProfileDoesNotTrustAttestationsDerivedFromThePublicDefaultKey() throws Exception {
        var environment = new MockEnvironment();
        environment.setActiveProfiles("dev");
        var demoKey = new InternalServiceKey("", environment);
        var demo = new UserContextInterceptor(jwtUtil, demoKey, null);
        long now = System.currentTimeMillis();
        var request = attestedRequest("/api/seckill/42/buy",
                attestation(derivedKey(demoKey.value()), now, now / 1000 + 60));
        assertRejected(demo, request, ResultCode.UNAUTHORIZED);
    }

    private static void assertRejected(UserContextInterceptor target, MockHttpServletRequest request, ResultCode expected) {
        var response = new MockHttpServletResponse();
        BizException exception = assertThrows(BizException.class,
                () -> target.preHandle(request, response, new Object()));
        assertEquals(expected.getCode(), exception.getCode());
        assertEquals(expected.getCode(), response.getStatus());
        assertNull(UserContext.get());
    }

    private static MockHttpServletRequest attestedRequest(String uri, String attestation) {
        var request = new MockHttpServletRequest("POST", uri);
        request.addHeader("X-Gateway-Auth", attestation);
        return request;
    }

    private static byte[] derivedKey(String key) throws Exception {
        return hmac(key.getBytes(StandardCharsets.UTF_8), "mall-gateway-auth-v1");
    }

    private static String attestation(byte[] key, long issuedAt, long expiry) throws Exception {
        String payload = "42|" + encode("MERCHANT") + "|" + encode("merchant|品牌") + "|" + encode("trace|id")
                + "|" + expiry + "|" + issuedAt;
        String signed = "v1." + encode(payload);
        return signed + "." + Base64.getUrlEncoder().withoutPadding().encodeToString(hmac(key, signed));
    }

    private static String encode(String value) {
        return Base64.getUrlEncoder().withoutPadding().encodeToString(value.getBytes(StandardCharsets.UTF_8));
    }

    private static byte[] hmac(byte[] key, String value) throws Exception {
        Mac mac = Mac.getInstance("HmacSHA256");
        mac.init(new SecretKeySpec(key, "HmacSHA256"));
        return mac.doFinal(value.getBytes(StandardCharsets.UTF_8));
    }
}
