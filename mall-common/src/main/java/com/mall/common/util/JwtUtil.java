package com.mall.common.util;

import com.mall.common.constants.CommonConstant;
import com.mall.common.config.ExplicitDemoProfile;
import io.jsonwebtoken.Claims;
import io.jsonwebtoken.JwtParser;
import io.jsonwebtoken.Jwts;
import io.jsonwebtoken.security.Keys;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import org.springframework.core.env.Environment;
import org.springframework.util.StringUtils;

import javax.crypto.SecretKey;
import java.nio.charset.StandardCharsets;
import java.util.Date;
import java.util.UUID;

/**
 * JWT 工具。生产环境密钥应从配置中心/KMS 注入，且长度不少于 32 字节。
 */
@Component
public final class JwtUtil {

    public static final String HEADER = "Authorization";
    public static final String PREFIX = "Bearer ";
    private static final String LOCAL_SIGNING_KEY = "mall-coupon-platform-default-secret-key-2026";

    private final SecretKey key;
    private final JwtParser jwtParser;
    private final long expireMillis;

    @Autowired
    public JwtUtil(@Value("${mall.jwt.secret:}") String secret,
                   @Value("${mall.jwt.expire-seconds:86400}") long expireSeconds, Environment environment) {
        this(configuredSecret(secret, environment.getActiveProfiles()), expireSeconds);
    }

    private static String configuredSecret(String secret, String[] profiles) {
        if (StringUtils.hasText(secret) && !LOCAL_SIGNING_KEY.equals(secret.trim())
                && !"please-replace-with-k8s-secret-in-production".equals(secret.trim())) {
            return secret;
        }
        if (ExplicitDemoProfile.active(profiles)) {
            return LOCAL_SIGNING_KEY;
        }
        throw new IllegalStateException("Configure a private JWT_SECRET for this deployment");
    }

    public JwtUtil(String secret, long expireSeconds) {
        this.key = Keys.hmacShaKeyFor(secret.getBytes(StandardCharsets.UTF_8));
        this.jwtParser = Jwts.parser().verifyWith(key).build();
        this.expireMillis = expireSeconds * 1000L;
    }

    public String generateToken(Long userId, String username) {
        return generateToken(userId, username, CommonConstant.ROLE_USER);
    }

    public String generateToken(Long userId, String username, String role) {
        return issue(userId, username, role, null);
    }

    public String merchantToken(long userId, String binding) {
        return issue(userId, "merchant-" + userId, CommonConstant.ROLE_MERCHANT, binding);
    }

    private String issue(Long userId, String username, String role, String binding) {
        Date now = new Date();
        String safeRole = StringUtils.hasText(role) ? role.toUpperCase() : CommonConstant.ROLE_USER;
        return Jwts.builder()
                .id(UUID.randomUUID().toString().replace("-", ""))
                .subject(String.valueOf(userId))
                .claim("userId", userId)
                .claim("username", username)
                .claim("role", safeRole)
                .claim("merchantBinding", binding)
                .issuedAt(now)
                .expiration(new Date(now.getTime() + expireMillis))
                .signWith(key)
                .compact();
    }

    public String parseJti(String token) {
        Claims claims = parseClaims(token);
        return claims == null ? null : claims.getId();
    }

    /** 解析失败返回 null，由调用方决定是否放行 */
    public Long parseUserId(String token) {
        Claims claims = parseClaims(token);
        if (claims == null) {
            return null;
        }
        Object userId = claims.get("userId");
        return userId == null ? null : Long.valueOf(userId.toString());
    }

    public String parseRole(String token) {
        Claims claims = parseClaims(token);
        if (claims == null) {
            return CommonConstant.ROLE_USER;
        }
        Object role = claims.get("role");
        return role == null || role.toString().isBlank() ? CommonConstant.ROLE_USER : role.toString();
    }

    public Claims parseClaims(String token) {
        if (!StringUtils.hasText(token)) {
            return null;
        }
        try {
            String raw = token.startsWith(PREFIX) ? token.substring(PREFIX.length()) : token;
            return jwtParser.parseSignedClaims(raw).getPayload();
        } catch (Exception e) {
            return null;
        }
    }
}
