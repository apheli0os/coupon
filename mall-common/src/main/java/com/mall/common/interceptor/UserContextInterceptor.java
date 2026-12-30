package com.mall.common.interceptor;

import com.mall.common.ResultCode;
import com.mall.common.config.InternalServiceKey;
import com.mall.common.constants.CommonConstant;
import com.mall.common.constants.RedisKey;
import com.mall.common.context.UserContext;
import com.mall.common.exception.BizException;
import com.mall.common.util.JwtUtil;
import com.mall.common.util.LuaScriptExecutor;
import io.micrometer.core.instrument.MeterRegistry;
import io.jsonwebtoken.Claims;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.redisson.api.RedissonClient;
import org.redisson.spring.data.connection.RedissonConnectionFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.http.server.PathContainer;
import org.springframework.stereotype.Component;
import org.springframework.util.StringUtils;
import org.springframework.web.servlet.AsyncHandlerInterceptor;
import org.springframework.web.servlet.HandlerMapping;
import org.springframework.web.util.UriUtils;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;

@Component
public class UserContextInterceptor implements AsyncHandlerInterceptor {

    private final JwtUtil jwtUtil;
    private final String internalKey;
    private final ObjectProvider<StringRedisTemplate> redisProvider;
    private final GatewayAuthVerifier gatewayAuth;
    private ClaimRevocationChecks claimChecks;

    @Autowired(required = false)
    void configureClaimChecks(@Value("${mall.coupon.issue.revocation-wait-us:-1}") long waitMicros,
                              MeterRegistry registry, ObjectProvider<RedissonClient> clients,
                              ObjectProvider<LuaScriptExecutor> scripts) {
        if (waitMicros < 0) {
            return;
        }
        StringRedisTemplate redis = redisProvider.getObject();
        var client = clients.getIfUnique();
        boolean standalone = client != null && client.getConfig().isSingleConfig()
                && redis.getConnectionFactory() instanceof RedissonConnectionFactory;
        var executor = scripts.getIfUnique();
        if (executor == null || !executor.usesTemplate(redis)) {
            executor = new LuaScriptExecutor(redis);
        }
        claimChecks = new ClaimRevocationChecks(redis, executor, registry, standalone ? waitMicros : 0);
    }

    public UserContextInterceptor(JwtUtil jwtUtil, InternalServiceKey internalKey, ObjectProvider<StringRedisTemplate> redisProvider) {
        this.jwtUtil = jwtUtil;
        this.internalKey = internalKey.value();
        this.redisProvider = redisProvider;
        this.gatewayAuth = new GatewayAuthVerifier(this.internalKey);
    }

    @Override
    public boolean preHandle(HttpServletRequest request, HttpServletResponse response, Object handler) {
        try {
            return authenticate(request);
        } catch (BizException e) {
            if (e.getCode() == ResultCode.UNAUTHORIZED.getCode() || e.getCode() == ResultCode.FORBIDDEN.getCode()) {
                response.setStatus(e.getCode());
            }
            throw e;
        }
    }

    private boolean authenticate(HttpServletRequest request) {
        UserContext.clear();
        if (isInternalUri(request.getRequestURI())) {
            String supplied = request.getHeader(CommonConstant.INTERNAL_AUTH_HEADER);
            if (!matchesInternalKey(supplied)) {
                throw new BizException(ResultCode.FORBIDDEN, "禁止访问内部接口");
            }
        }
        String attestation = request.getHeader(GatewayAuthVerifier.HEADER);
        if (attestation != null) {
            var headers = request.getHeaders(GatewayAuthVerifier.HEADER);
            headers.nextElement();
            GatewayAuthVerifier.Identity identity = headers.hasMoreElements() ? null
                    : gatewayAuth.verify(attestation, System.currentTimeMillis());
            if (identity == null) {
                throw new BizException(ResultCode.UNAUTHORIZED, "登录已失效，请重新登录");
            }
            UserContext.set(identity.userId(), identity.role(), identity.merchantBinding());
            return true;
        }
        var checks = claimChecks != null && "POST".equals(request.getMethod())
                && "/api/coupon/claim/{templateId}/requests".equals(request.getAttribute(HandlerMapping.BEST_MATCHING_PATTERN_ATTRIBUTE))
                ? claimChecks : null;
        long started = checks == null ? 0 : System.nanoTime();
        Claims claims = jwtUtil.parseClaims(request.getHeader(JwtUtil.HEADER));
        if (checks != null) {
            checks.verified(started);
        }
        if (claims != null) {
            Long userId = parseUserId(claims.get("userId"));
            if (userId != null) {
                verifyNotBlacklisted(claims, checks);
                Object roleClaim = claims.get("role");
                String roleText = roleClaim == null ? "" : roleClaim.toString();
                String role = roleText.isBlank() ? CommonConstant.ROLE_USER : roleText;
                UserContext.set(userId, role, claims.get("merchantBinding", String.class));
            }
        }
        return true;
    }

    private Long parseUserId(Object claim) {
        if (claim == null) {
            return null;
        }
        try {
            return Long.valueOf(claim.toString());
        } catch (NumberFormatException ignored) {
            return null;
        }
    }

    private void verifyNotBlacklisted(Claims claims, ClaimRevocationChecks checks) {
        StringRedisTemplate redis = redisProvider == null ? null : redisProvider.getIfAvailable();
        if (redis == null) {
            if (checks != null) {
                throw new BizException(ResultCode.SYSTEM_ERROR, "鉴权服务暂不可用，请稍后重试");
            }
            return;
        }
        if (!StringUtils.hasText(claims.getId())) {
            throw new BizException(ResultCode.UNAUTHORIZED, "登录已失效，请重新登录");
        }
        Boolean blacklisted;
        try {
            String key = RedisKey.jwtBlacklist(claims.getId());
            if (checks == null) {
                blacklisted = redis.hasKey(key);
            } else {
                blacklisted = checks.revoked(redis, key);
            }
        } catch (Exception e) {
            throw new BizException(ResultCode.SYSTEM_ERROR, "鉴权服务暂不可用，请稍后重试");
        }
        if (blacklisted == null) {
            throw new BizException(ResultCode.SYSTEM_ERROR, "鉴权服务暂不可用，请稍后重试");
        }
        boolean expired = checks != null && claims.getExpiration() != null
                && claims.getExpiration().getTime() <= System.currentTimeMillis();
        if (blacklisted || expired) {
            throw new BizException(ResultCode.UNAUTHORIZED, "登录已失效，请重新登录");
        }
    }

    private boolean matchesInternalKey(String supplied) {
        if (!StringUtils.hasText(supplied) || !StringUtils.hasText(internalKey)) {
            return false;
        }
        return MessageDigest.isEqual(
                internalKey.getBytes(StandardCharsets.UTF_8),
                supplied.getBytes(StandardCharsets.UTF_8));
    }

    private boolean isInternalUri(String uri) {
        if (!StringUtils.hasText(uri) || !mayContainInternalSegment(uri)) {
            return false;
        }
        PathContainer path = PathContainer.parsePath(uri);
        for (PathContainer.Element element : path.elements()) {
            if (element instanceof PathContainer.PathSegment segment) {
                if (isInternalSegment(segment.valueToMatch()) || isInternalSegment(segment.value())) {
                    return true;
                }
            }
        }
        for (String rawSegment : uri.split("/")) {
            if (isInternalSegment(rawSegment)) {
                return true;
            }
        }
        return false;
    }

    private static boolean mayContainInternalSegment(String uri) {
        int length = uri.length();
        for (int i = 0; i < length; i++) {
            char ch = uri.charAt(i);
            if (ch == '%' || ch > 127) {
                return true;
            }
            if ((ch == 'i' || ch == 'I') && i + 8 <= length && uri.regionMatches(true, i, "internal", 0, 8)) {
                return true;
            }
        }
        return false;
    }

    private boolean isInternalSegment(String segment) {
        if (!StringUtils.hasText(segment)) {
            return false;
        }
        if ("internal".equalsIgnoreCase(stripMatrix(segment))) {
            return true;
        }
        try {
            String decoded = UriUtils.decode(segment, StandardCharsets.UTF_8);
            return "internal".equalsIgnoreCase(stripMatrix(decoded));
        } catch (IllegalArgumentException ignored) {
            return false;
        }
    }

    private String stripMatrix(String segment) {
        int semi = segment.indexOf(';');
        return semi >= 0 ? segment.substring(0, semi) : segment;
    }

    @Override
    public void afterConcurrentHandlingStarted(HttpServletRequest request, HttpServletResponse response, Object handler) {
        UserContext.clear();
    }

    @Override
    public void afterCompletion(HttpServletRequest request, HttpServletResponse response,
                                Object handler, Exception ex) {
        UserContext.clear();
    }
}
