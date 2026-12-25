package com.mall.common.interceptor;

import com.mall.common.ResultCode;
import com.mall.common.config.InternalServiceKey;
import com.mall.common.constants.CommonConstant;
import com.mall.common.constants.RedisKey;
import com.mall.common.context.UserContext;
import com.mall.common.exception.BizException;
import com.mall.common.util.JwtUtil;
import io.jsonwebtoken.Claims;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.http.server.PathContainer;
import org.springframework.stereotype.Component;
import org.springframework.util.StringUtils;
import org.springframework.web.servlet.AsyncHandlerInterceptor;
import org.springframework.web.util.UriUtils;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;

@Component
public class UserContextInterceptor implements AsyncHandlerInterceptor {

    private final JwtUtil jwtUtil;
    private final String internalKey;
    private final ObjectProvider<StringRedisTemplate> redisProvider;
    private final GatewayAuthVerifier gatewayAuth;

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
        Claims claims = jwtUtil.parseClaims(request.getHeader(JwtUtil.HEADER));
        if (claims != null) {
            Long userId = parseUserId(claims.get("userId"));
            if (userId != null) {
                verifyNotBlacklisted(claims);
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

    private void verifyNotBlacklisted(Claims claims) {
        StringRedisTemplate redis = redisProvider == null ? null : redisProvider.getIfAvailable();
        if (redis == null) {
            return;
        }
        if (!StringUtils.hasText(claims.getId())) {
            throw new BizException(ResultCode.UNAUTHORIZED, "登录已失效，请重新登录");
        }
        Boolean blacklisted;
        try {
            blacklisted = redis.hasKey(RedisKey.jwtBlacklist(claims.getId()));
        } catch (Exception e) {
            throw new BizException(ResultCode.SYSTEM_ERROR, "鉴权服务暂不可用，请稍后重试");
        }
        if (Boolean.TRUE.equals(blacklisted)) {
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
        if (!StringUtils.hasText(uri)) {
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
