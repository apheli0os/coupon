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
import java.util.Arrays;
import java.util.Date;
import java.util.HashMap;
import java.util.Map;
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
    private static final JsonFactory JSON_FACTORY = new JsonFactory();
    private static final byte[] BASE64URL = new byte[128];
    private static final Claims FALLBACK = new ParsedJwtClaims(Map.of());

    static {
        Arrays.fill(BASE64URL, (byte) -1);
        for (int c = 'A'; c <= 'Z'; c++) {
            BASE64URL[c] = (byte) (c - 'A');
        }
        for (int c = 'a'; c <= 'z'; c++) {
            BASE64URL[c] = (byte) (c - 'a' + 26);
        }
        for (int c = '0'; c <= '9'; c++) {
            BASE64URL[c] = (byte) (c - '0' + 52);
        }
        BASE64URL['-'] = 62;
        BASE64URL['_'] = 63;
    }

    private final SecretKey key;
    private final JwtParser jwtParser;
    private final long expireMillis;
    private final String fastHeader;
    private final int fastSignatureBytes;
    private final ThreadLocal<Mac> fastMac;
    private final ThreadLocal<byte[]> fastSigningBuffer = ThreadLocal.withInitial(() -> new byte[512]);
    private final ThreadLocal<byte[]> fastDecodeBuffer = ThreadLocal.withInitial(() -> new byte[512]);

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
        byte[] sigBuf = ensureBuffer(fastDecodeBuffer, fastSignatureBytes);
        int sigLen = decodeBase64Url(raw, dot2 + 1, raw.length(), sigBuf);
        if (sigLen != fastSignatureBytes) {
            return null;
        }
        byte[] signInput = ensureBuffer(fastSigningBuffer, dot2);
        for (int i = 0; i < dot2; i++) {
            char ch = raw.charAt(i);
            if (ch >= 128) {
                return null;
            }
            if (i != dot1 && BASE64URL[ch] < 0) {
                return FALLBACK;
            }
            signInput[i] = (byte) ch;
        }
        Mac mac = fastMac.get();
        mac.reset();
        mac.update(signInput, 0, dot2);
        byte[] expected = mac.doFinal();
        if (!constantTimeEquals(expected, sigBuf, fastSignatureBytes)) {
            return null;
        }
        int payloadChars = dot2 - dot1 - 1;
        int maxPayloadBytes = (payloadChars * 3) / 4 + 3;
        byte[] payloadBuf = ensureBuffer(fastDecodeBuffer, maxPayloadBytes);
        int payloadLen = decodeBase64Url(raw, dot1 + 1, dot2, payloadBuf);
        if (payloadLen <= 0) {
            return FALLBACK;
        }
        return parsePayloadClaims(payloadBuf, payloadLen);
    }

    private static Claims parsePayloadClaims(byte[] payloadBuf, int payloadLen) {
        var claims = new HashMap<String, Object>(12);
        try (JsonParser parser = JSON_FACTORY.createParser(payloadBuf, 0, payloadLen)) {
            if (parser.nextToken() != JsonToken.START_OBJECT) {
                return FALLBACK;
            }
            while (parser.nextToken() != JsonToken.END_OBJECT) {
                if (parser.currentToken() != JsonToken.FIELD_NAME) {
                    return FALLBACK;
                }
                String name = parser.currentName();
                JsonToken valueToken = parser.nextToken();
                if (valueToken == null) {
                    return FALLBACK;
                }
                switch (valueToken) {
                    case VALUE_STRING -> claims.put(name, parser.getText());
                    case VALUE_NUMBER_INT -> {
                        JsonParser.NumberType type = parser.getNumberType();
                        if (type == JsonParser.NumberType.INT) {
                            claims.put(name, parser.getIntValue());
                        } else if (type == JsonParser.NumberType.LONG) {
                            claims.put(name, parser.getLongValue());
                        } else {
                            return FALLBACK;
                        }
                    }
                    case VALUE_TRUE -> claims.put(name, Boolean.TRUE);
                    case VALUE_FALSE -> claims.put(name, Boolean.FALSE);
                    case VALUE_NULL -> claims.put(name, null);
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
        long now = System.currentTimeMillis();
        Object exp = claims.get(Claims.EXPIRATION);
        if (exp != null) {
            if (!(exp instanceof Number number)) {
                return FALLBACK;
            }
            long expMillis = number.longValue() * 1000L;
            if (now >= expMillis + CLOCK_BOUNDARY_FALLBACK_MS) {
                return null;
            }
            if (now >= expMillis - CLOCK_BOUNDARY_FALLBACK_MS) {
                return FALLBACK;
            }
        }
        Object nbf = claims.get(Claims.NOT_BEFORE);
        if (nbf != null) {
            if (!(nbf instanceof Number number)) {
                return FALLBACK;
            }
            long nbfMillis = number.longValue() * 1000L;
            if (now + CLOCK_BOUNDARY_FALLBACK_MS < nbfMillis) {
                return null;
            }
            if (now <= nbfMillis + CLOCK_BOUNDARY_FALLBACK_MS) {
                return FALLBACK;
            }
        }
        return new ParsedJwtClaims(claims);
    }

    private static byte[] ensureBuffer(ThreadLocal<byte[]> holder, int needed) {
        byte[] current = holder.get();
        if (current.length >= needed) {
            return current;
        }
        byte[] resized = new byte[Math.max(needed, current.length * 2)];
        holder.set(resized);
        return resized;
    }

    private static int decodeBase64Url(String source, int start, int end, byte[] target) {
        int len = end - start;
        int rem = len & 3;
        if (len <= 0 || rem == 1) {
            return -1;
        }
        int out = 0;
        int i = start;
        int fullEnd = end - rem;
        while (i < fullEnd) {
            int b0 = decodeChar(source.charAt(i));
            int b1 = decodeChar(source.charAt(i + 1));
            int b2 = decodeChar(source.charAt(i + 2));
            int b3 = decodeChar(source.charAt(i + 3));
            if ((b0 | b1 | b2 | b3) < 0) {
                return -1;
            }
            int combined = b0 << 18 | b1 << 12 | b2 << 6 | b3;
            target[out++] = (byte) (combined >> 16);
            target[out++] = (byte) (combined >> 8);
            target[out++] = (byte) combined;
            i += 4;
        }
        if (rem == 2) {
            int b0 = decodeChar(source.charAt(i));
            int b1 = decodeChar(source.charAt(i + 1));
            if ((b0 | b1) < 0 || (b1 & 0x0f) != 0) {
                return -1;
            }
            target[out++] = (byte) (b0 << 2 | b1 >> 4);
        } else if (rem == 3) {
            int b0 = decodeChar(source.charAt(i));
            int b1 = decodeChar(source.charAt(i + 1));
            int b2 = decodeChar(source.charAt(i + 2));
            if ((b0 | b1 | b2) < 0 || (b2 & 0x03) != 0) {
                return -1;
            }
            int combined = b0 << 10 | b1 << 4 | b2 >> 2;
            target[out++] = (byte) (combined >> 8);
            target[out++] = (byte) combined;
        }
        return out;
    }

    private static int decodeChar(char ch) {
        return ch < 128 ? BASE64URL[ch] : -1;
    }

    private static boolean constantTimeEquals(byte[] expected, byte[] actual, int len) {
        if (expected.length != len || actual.length < len) {
            return false;
        }
        if (actual.length == len) {
            return MessageDigest.isEqual(expected, actual);
        }
        int diff = 0;
        for (int i = 0; i < len; i++) {
            diff |= expected[i] ^ actual[i];
        }
        return diff == 0;
    }
}
