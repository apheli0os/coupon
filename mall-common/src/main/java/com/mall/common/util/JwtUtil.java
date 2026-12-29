package com.mall.common.util;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonToken;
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

import javax.crypto.Mac;
import javax.crypto.SecretKey;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.util.Base64;
import java.util.Date;
import java.util.HashMap;
import java.util.UUID;

@Component
public final class JwtUtil {

    public static final String HEADER = "Authorization";
    public static final String PREFIX = "Bearer ";
    private static final String LOCAL_SIGNING_KEY = "mall-coupon-platform-default-secret-key-2026";
    private static final String HEADER_HS256 = "eyJhbGciOiJIUzI1NiJ9";
    private static final String HEADER_HS384 = "eyJhbGciOiJIUzM4NCJ9";
    private static final String HEADER_HS512 = "eyJhbGciOiJIUzUxMiJ9";
    private static final int MAX_FAST_TOKEN_LENGTH = 4096;
    private static final long CLOCK_BOUNDARY_FALLBACK_MS = 1000L;
    private static final JsonFactory JSON_FACTORY = new JsonFactory()
            .enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION);
    private static final Base64.Decoder URL_DECODER = Base64.getUrlDecoder();
    private static final Claims FALLBACK = Jwts.claims().build();

    private final SecretKey key;
    private final JwtParser jwtParser;
    private final long expireMillis;
    private final String fastHeader;
    private final int fastSignatureBytes;
    private final ThreadLocal<Mac> fastMac;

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
        String algorithm = this.key.getAlgorithm();
        switch (algorithm) {
            case "HmacSHA256" -> {
                this.fastHeader = HEADER_HS256;
                this.fastSignatureBytes = 32;
            }
            case "HmacSHA384" -> {
                this.fastHeader = HEADER_HS384;
                this.fastSignatureBytes = 48;
            }
            case "HmacSHA512" -> {
                this.fastHeader = HEADER_HS512;
                this.fastSignatureBytes = 64;
            }
            default -> {
                this.fastHeader = null;
                this.fastSignatureBytes = 0;
            }
        }
        this.fastMac = this.fastHeader == null ? null : ThreadLocal.withInitial(() -> newMac(algorithm, this.key));
    }

    private static Mac newMac(String algorithm, SecretKey secretKey) {
        try {
            Mac mac = Mac.getInstance(algorithm);
            mac.init(secretKey);
            return mac;
        } catch (GeneralSecurityException failure) {
            throw new IllegalStateException(failure);
        }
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
            Claims fast = parseClaimsFast(raw);
            if (fast != FALLBACK) {
                return fast;
            }
            return jwtParser.parseSignedClaims(raw).getPayload();
        } catch (Exception e) {
            return null;
        }
    }

    private Claims parseClaimsFast(String raw) {
        if (fastHeader == null || raw.length() > MAX_FAST_TOKEN_LENGTH) {
            return FALLBACK;
        }
        int dot1 = raw.indexOf('.');
        if (dot1 != fastHeader.length() || !raw.startsWith(fastHeader)) {
            return FALLBACK;
        }
        int dot2 = raw.indexOf('.', dot1 + 1);
        if (dot2 <= dot1 + 1 || dot2 >= raw.length() - 1 || raw.indexOf('.', dot2 + 1) >= 0) {
            return null;
        }
        int signatureLength = (fastSignatureBytes * 8 + 5) / 6;
        if (raw.length() - dot2 - 1 != signatureLength || !isCompactAscii(raw, dot1)) {
            return FALLBACK;
        }
        byte[] signature = URL_DECODER.decode(raw.substring(dot2 + 1));
        Mac mac = fastMac.get();
        byte[] expected = mac.doFinal(raw.substring(0, dot2).getBytes(StandardCharsets.US_ASCII));
        if (!MessageDigest.isEqual(expected, signature)) {
            return null;
        }
        return parsePayloadClaims(URL_DECODER.decode(raw.substring(dot1 + 1, dot2)));
    }

    private static boolean isCompactAscii(String raw, int dot) {
        for (int i = dot + 1; i < raw.length(); i++) {
            char c = raw.charAt(i);
            if (c != '.' && c != '-' && c != '_' && !(c >= '0' && c <= '9')
                    && !(c >= 'A' && c <= 'Z') && !(c >= 'a' && c <= 'z')) {
                return false;
            }
        }
        return true;
    }

    private static Claims parsePayloadClaims(byte[] payload) {
        var claims = new HashMap<String, Object>(12);
        try (JsonParser parser = JSON_FACTORY.createParser(payload)) {
            if (parser.nextToken() != JsonToken.START_OBJECT) {
                return FALLBACK;
            }
            while (parser.nextToken() != JsonToken.END_OBJECT) {
                if (parser.currentToken() != JsonToken.FIELD_NAME) {
                    return FALLBACK;
                }
                String name = parser.currentName();
                JsonToken token = parser.nextToken();
                switch (name) {
                    case Claims.ID, Claims.SUBJECT, "role", "username", "merchantBinding" -> {
                        if (token != JsonToken.VALUE_STRING || parser.getText().isBlank()) {
                            return FALLBACK;
                        }
                        claims.put(name, parser.getText());
                    }
                    case Claims.EXPIRATION, Claims.ISSUED_AT, "userId" -> {
                        if (token != JsonToken.VALUE_NUMBER_INT) {
                            return FALLBACK;
                        }
                        Number value = parser.getNumberValue();
                        if (!(value instanceof Integer || value instanceof Long) || value.longValue() < 1
                                || (!"userId".equals(name) && value.longValue() > 253402300799L)) {
                            return FALLBACK;
                        }
                        claims.put(name, value);
                    }
                    default -> {
                        return FALLBACK;
                    }
                }
            }
            if (parser.nextToken() != null) {
                return FALLBACK;
            }
        } catch (IOException malformed) {
            return FALLBACK;
        }
        if (!(claims.get(Claims.EXPIRATION) instanceof Number exp)
                || !claims.containsKey(Claims.ID) || !claims.containsKey(Claims.ISSUED_AT)
                || !claims.containsKey("userId") || !claims.get("userId").toString().equals(claims.get(Claims.SUBJECT))
                || System.currentTimeMillis() >= exp.longValue() * 1000L - CLOCK_BOUNDARY_FALLBACK_MS) {
            return FALLBACK;
        }
        return Jwts.claims().add(claims).build();
    }
}
