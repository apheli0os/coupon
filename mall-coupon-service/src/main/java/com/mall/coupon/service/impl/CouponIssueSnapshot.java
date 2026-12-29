package com.mall.coupon.service.impl;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.JsonToken;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.ObjectWriter;
import com.mall.common.message.CouponClaimMessage;
import com.mall.common.trace.TraceIdSupport;
import com.mall.coupon.domain.entity.CouponTemplate;
import com.mall.coupon.domain.entity.UserCoupon;
import com.mall.coupon.domain.enums.CouponEnums;
import com.mall.coupon.domain.model.CouponIssue;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.math.BigDecimal;
import java.time.DateTimeException;
import java.time.LocalDateTime;
import java.util.Objects;

@Component
public class CouponIssueSnapshot {
    private static final char DATE_SEPARATOR_NONE = 0;
    private static final ThreadLocal<StringBuilder> ENCODE_BUFFER = ThreadLocal.withInitial(() -> new StringBuilder(512));

    private final ObjectMapper json;
    private final ObjectWriter writer;
    private final boolean quoteLongs;
    private final char dateSeparator;

    public CouponIssueSnapshot(ObjectMapper json) {
        this.json = json;
        this.writer = json == null ? null : json.writerFor(CouponClaimMessage.class);
        boolean longsQuoted = false;
        char separator = DATE_SEPARATOR_NONE;
        if (this.writer != null) {
            try {
                var probe = new CouponClaimMessage();
                probe.setId(1L);
                probe.setCreateTime(LocalDateTime.of(2026, 1, 2, 3, 4, 5));
                String sample = this.writer.writeValueAsString(probe);
                if (sample != null) {
                    longsQuoted = sample.contains("\"id\":\"1\"");
                    if (sample.contains("\"createTime\":\"2026-01-02T03:04:05\"")) {
                        separator = 'T';
                    } else if (sample.contains("\"createTime\":\"2026-01-02 03:04:05\"")) {
                        separator = ' ';
                    }
                }
            } catch (RuntimeException | JsonProcessingException ignored) {
                separator = DATE_SEPARATOR_NONE;
            }
        }
        this.quoteLongs = longsQuoted;
        this.dateSeparator = separator;
    }

    static CouponClaimMessage create(CouponTemplate template, long user, long id, LocalDateTime now) {
        return create(template, user, id, now, TraceIdSupport.currentOrNew());
    }

    static CouponClaimMessage create(CouponTemplate template, long user, long id, LocalDateTime now, String traceId) {
        CouponClaimMessage message = new CouponClaimMessage();
        message.setId(id);
        message.setTemplateId(template.getId());
        message.setUserId(user);
        message.setMerchantId(template.getMerchantId());
        message.setCouponName(template.getName());
        message.setType(template.getType());
        message.setDiscountValue(template.getDiscountValue());
        message.setMaxDiscountAmount(template.getMaxDiscountAmount());
        message.setThreshold(template.getThreshold());
        message.setTarget(Objects.requireNonNullElse(template.getTarget(), CouponEnums.TARGET_ALL));
        message.setProductCode(template.getProductCode());
        message.setStatus(CouponEnums.COUPON_UNUSED);
        message.setCreateTime(now);
        message.setUpdateTime(now);
        LocalDateTime validUntil = now.plusDays(template.getValidDays());
        message.setExpireTime(validUntil.isAfter(template.getEndTime()) ? template.getEndTime() : validUntil);
        message.setReservationTracked(true);
        message.setOriginTraceId(TraceIdSupport.normalizeOrCreate(traceId));
        return message;
    }

    String encode(CouponClaimMessage message) {
        if (message != null && dateSeparator != DATE_SEPARATOR_NONE && canEncodeFast(message)) {
            return encodeFast(message);
        }
        try {
            return writer != null ? writer.writeValueAsString(message) : json.writeValueAsString(message);
        } catch (JsonProcessingException failure) {
            throw new DataIntegrityViolationException("Cannot persist coupon snapshot", failure);
        }
    }

    private static boolean canEncodeFast(CouponClaimMessage message) {
        return wholeSecondOrNull(message.getExpireTime())
                && wholeSecondOrNull(message.getCreateTime())
                && wholeSecondOrNull(message.getUpdateTime());
    }

    private static boolean wholeSecondOrNull(LocalDateTime time) {
        return time == null || time.getNano() == 0;
    }

    private String encodeFast(CouponClaimMessage m) {
        StringBuilder sb = ENCODE_BUFFER.get();
        sb.setLength(0);
        sb.append('{');
        appendLongField(sb, "id", m.getId(), false);
        appendLongField(sb, "userId", m.getUserId(), true);
        appendLongField(sb, "templateId", m.getTemplateId(), true);
        appendLongField(sb, "merchantId", m.getMerchantId(), true);
        appendStringField(sb, "couponName", m.getCouponName());
        appendIntField(sb, "type", m.getType());
        appendDecimalField(sb, "discountValue", m.getDiscountValue());
        appendDecimalField(sb, "maxDiscountAmount", m.getMaxDiscountAmount());
        appendDecimalField(sb, "threshold", m.getThreshold());
        appendIntField(sb, "target", m.getTarget());
        appendStringField(sb, "productCode", m.getProductCode());
        appendIntField(sb, "status", m.getStatus());
        appendDateTimeField(sb, "expireTime", m.getExpireTime());
        appendDateTimeField(sb, "createTime", m.getCreateTime());
        appendDateTimeField(sb, "updateTime", m.getUpdateTime());
        appendBooleanField(sb, "reservationTracked", m.getReservationTracked());
        appendStringField(sb, "originTraceId", m.getOriginTraceId());
        sb.append('}');
        String result = sb.toString();
        if (sb.capacity() > 4096) {
            ENCODE_BUFFER.set(new StringBuilder(512));
        }
        return result;
    }

    private void appendLongField(StringBuilder sb, String name, Long value, boolean comma) {
        if (comma) {
            sb.append(',');
        }
        sb.append('"').append(name).append("\":");
        if (value == null) {
            sb.append("null");
        } else if (quoteLongs) {
            sb.append('"').append(value.longValue()).append('"');
        } else {
            sb.append(value.longValue());
        }
    }

    private static void appendIntField(StringBuilder sb, String name, Integer value) {
        sb.append(",\"").append(name).append("\":");
        if (value == null) {
            sb.append("null");
        } else {
            sb.append(value.intValue());
        }
    }

    private static void appendBooleanField(StringBuilder sb, String name, Boolean value) {
        sb.append(",\"").append(name).append("\":");
        if (value == null) {
            sb.append("null");
        } else {
            sb.append(value.booleanValue());
        }
    }

    private static void appendDecimalField(StringBuilder sb, String name, BigDecimal value) {
        sb.append(",\"").append(name).append("\":");
        if (value == null) {
            sb.append("null");
        } else {
            sb.append(value);
        }
    }

    private static void appendStringField(StringBuilder sb, String name, String value) {
        sb.append(",\"").append(name).append("\":");
        if (value == null) {
            sb.append("null");
            return;
        }
        sb.append('"');
        for (int i = 0; i < value.length(); i++) {
            char ch = value.charAt(i);
            if (ch == '"' || ch == '\\') {
                sb.append('\\').append(ch);
            } else if (ch < 0x20) {
                switch (ch) {
                    case '\b' -> sb.append("\\b");
                    case '\f' -> sb.append("\\f");
                    case '\n' -> sb.append("\\n");
                    case '\r' -> sb.append("\\r");
                    case '\t' -> sb.append("\\t");
                    default -> {
                        sb.append("\\u00");
                        sb.append(Character.forDigit(ch >> 4 & 0xf, 16));
                        sb.append(Character.forDigit(ch & 0xf, 16));
                    }
                }
            } else {
                sb.append(ch);
            }
        }
        sb.append('"');
    }

    private void appendDateTimeField(StringBuilder sb, String name, LocalDateTime value) {
        sb.append(",\"").append(name).append("\":");
        if (value == null) {
            sb.append("null");
            return;
        }
        sb.append('"');
        int year = value.getYear();
        sb.append((char) ('0' + year / 1000 % 10));
        sb.append((char) ('0' + year / 100 % 10));
        sb.append((char) ('0' + year / 10 % 10));
        sb.append((char) ('0' + year % 10));
        sb.append('-');
        appendTwoDigits(sb, value.getMonthValue());
        sb.append('-');
        appendTwoDigits(sb, value.getDayOfMonth());
        sb.append(dateSeparator);
        appendTwoDigits(sb, value.getHour());
        sb.append(':');
        appendTwoDigits(sb, value.getMinute());
        sb.append(':');
        appendTwoDigits(sb, value.getSecond());
        sb.append('"');
    }

    private static void appendTwoDigits(StringBuilder sb, int value) {
        sb.append((char) ('0' + value / 10));
        sb.append((char) ('0' + value % 10));
    }

    CouponClaimMessage decode(CouponIssue issue) {
        try {
            var message = decodeFast(issue.payload());
            if (message == null) {
                message = json.readValue(issue.payload(), CouponClaimMessage.class);
            }
            if (message == null || !Objects.equals(message.getId(), issue.claimId())
                    || !Objects.equals(message.getTemplateId(), issue.templateId())
                    || !Objects.equals(message.getUserId(), issue.userId())
                    || !Objects.equals(message.getMerchantId(), issue.merchantId())) {
                throw new DataIntegrityViolationException("Coupon snapshot owner conflict");
            }
            return message;
        } catch (JsonProcessingException failure) {
            throw new DataIntegrityViolationException("Cannot decode coupon snapshot", failure);
        }
    }

    private CouponClaimMessage decodeFast(String payload) {
        if (payload == null) {
            return null;
        }
        JsonFactory factory = json == null ? null : json.getFactory();
        if (factory == null) {
            return null;
        }
        try (JsonParser parser = factory.createParser(payload)) {
            if (parser.nextToken() != JsonToken.START_OBJECT) {
                return null;
            }
            var message = new CouponClaimMessage();
            while (parser.nextToken() != JsonToken.END_OBJECT) {
                if (parser.currentToken() != JsonToken.FIELD_NAME) {
                    return null;
                }
                String field = parser.currentName();
                JsonToken token = parser.nextToken();
                if (token == null) {
                    return null;
                }
                if (token == JsonToken.VALUE_NULL) {
                    continue;
                }
                switch (field) {
                    case "id" -> {
                        Long value = readLong(parser, token);
                        if (value == null) {
                            return null;
                        }
                        message.setId(value);
                    }
                    case "userId" -> {
                        Long value = readLong(parser, token);
                        if (value == null) {
                            return null;
                        }
                        message.setUserId(value);
                    }
                    case "templateId" -> {
                        Long value = readLong(parser, token);
                        if (value == null) {
                            return null;
                        }
                        message.setTemplateId(value);
                    }
                    case "merchantId" -> {
                        Long value = readLong(parser, token);
                        if (value == null) {
                            return null;
                        }
                        message.setMerchantId(value);
                    }
                    case "couponName" -> {
                        if (token != JsonToken.VALUE_STRING) {
                            return null;
                        }
                        message.setCouponName(parser.getText());
                    }
                    case "type" -> {
                        Integer value = readInt(parser, token);
                        if (value == null) {
                            return null;
                        }
                        message.setType(value);
                    }
                    case "discountValue" -> {
                        BigDecimal value = readDecimal(parser, token);
                        if (value == null) {
                            return null;
                        }
                        message.setDiscountValue(value);
                    }
                    case "maxDiscountAmount" -> {
                        BigDecimal value = readDecimal(parser, token);
                        if (value == null) {
                            return null;
                        }
                        message.setMaxDiscountAmount(value);
                    }
                    case "threshold" -> {
                        BigDecimal value = readDecimal(parser, token);
                        if (value == null) {
                            return null;
                        }
                        message.setThreshold(value);
                    }
                    case "target" -> {
                        Integer value = readInt(parser, token);
                        if (value == null) {
                            return null;
                        }
                        message.setTarget(value);
                    }
                    case "productCode" -> {
                        if (token != JsonToken.VALUE_STRING) {
                            return null;
                        }
                        message.setProductCode(parser.getText());
                    }
                    case "status" -> {
                        Integer value = readInt(parser, token);
                        if (value == null) {
                            return null;
                        }
                        message.setStatus(value);
                    }
                    case "expireTime" -> {
                        LocalDateTime value = readDateTime(parser, token);
                        if (value == null) {
                            return null;
                        }
                        message.setExpireTime(value);
                    }
                    case "createTime" -> {
                        LocalDateTime value = readDateTime(parser, token);
                        if (value == null) {
                            return null;
                        }
                        message.setCreateTime(value);
                    }
                    case "updateTime" -> {
                        LocalDateTime value = readDateTime(parser, token);
                        if (value == null) {
                            return null;
                        }
                        message.setUpdateTime(value);
                    }
                    case "reservationTracked" -> {
                        if (token == JsonToken.VALUE_TRUE) {
                            message.setReservationTracked(Boolean.TRUE);
                        } else if (token == JsonToken.VALUE_FALSE) {
                            message.setReservationTracked(Boolean.FALSE);
                        } else {
                            return null;
                        }
                    }
                    case "originTraceId" -> {
                        if (token != JsonToken.VALUE_STRING) {
                            return null;
                        }
                        message.setOriginTraceId(parser.getText());
                    }
                    default -> {
                        return null;
                    }
                }
            }
            return parser.nextToken() == null ? message : null;
        } catch (IOException | NumberFormatException | DateTimeException fallback) {
            return null;
        }
    }

    private static Long readLong(JsonParser parser, JsonToken token) throws IOException {
        if (token == JsonToken.VALUE_NUMBER_INT) {
            return parser.getLongValue();
        }
        if (token == JsonToken.VALUE_STRING) {
            return parseLongChars(parser.getTextCharacters(), parser.getTextOffset(), parser.getTextLength());
        }
        return null;
    }

    private static Integer readInt(JsonParser parser, JsonToken token) throws IOException {
        if (token == JsonToken.VALUE_NUMBER_INT) {
            return parser.getIntValue();
        }
        if (token == JsonToken.VALUE_STRING) {
            Long parsed = parseLongChars(parser.getTextCharacters(), parser.getTextOffset(), parser.getTextLength());
            if (parsed == null || parsed < Integer.MIN_VALUE || parsed > Integer.MAX_VALUE) {
                return null;
            }
            return parsed.intValue();
        }
        return null;
    }

    private static Long parseLongChars(char[] buf, int off, int len) {
        if (len <= 0 || len > 20) {
            return null;
        }
        int start = off;
        boolean negative = buf[start] == '-';
        if (negative) {
            start++;
            if (start == off + len) {
                return null;
            }
        }
        long limit = negative ? Long.MIN_VALUE : -Long.MAX_VALUE;
        long multmin = limit / 10L;
        long result = 0;
        for (int i = start; i < off + len; i++) {
            int digit = buf[i] - '0';
            if (digit < 0 || digit > 9 || result < multmin) {
                return null;
            }
            result *= 10L;
            if (result < limit + digit) {
                return null;
            }
            result -= digit;
        }
        return negative ? result : -result;
    }

    private static BigDecimal readDecimal(JsonParser parser, JsonToken token) throws IOException {
        if (token != JsonToken.VALUE_NUMBER_FLOAT && token != JsonToken.VALUE_NUMBER_INT
                && token != JsonToken.VALUE_STRING) {
            return null;
        }
        return new BigDecimal(parser.getTextCharacters(), parser.getTextOffset(), parser.getTextLength());
    }

    private static LocalDateTime readDateTime(JsonParser parser, JsonToken token) throws IOException {
        if (token == JsonToken.VALUE_STRING) {
            return parseDateTimeChars(parser.getTextCharacters(), parser.getTextOffset(), parser.getTextLength());
        }
        if (token == JsonToken.START_ARRAY) {
            int[] parts = new int[7];
            int count = 0;
            while (parser.nextToken() != JsonToken.END_ARRAY) {
                if (parser.currentToken() != JsonToken.VALUE_NUMBER_INT || count >= parts.length) {
                    return null;
                }
                parts[count++] = parser.getIntValue();
            }
            if (count < 5) {
                return null;
            }
            return LocalDateTime.of(parts[0], parts[1], parts[2], parts[3], parts[4], parts[5], parts[6]);
        }
        return null;
    }

    private static LocalDateTime parseDateTimeChars(char[] buf, int off, int len) {
        if (len < 16 || buf[off + 4] != '-' || buf[off + 7] != '-'
                || buf[off + 10] != 'T' && buf[off + 10] != ' ' || buf[off + 13] != ':') {
            return null;
        }
        int year = digits(buf, off, 4);
        int month = digits(buf, off + 5, 2);
        int day = digits(buf, off + 8, 2);
        int hour = digits(buf, off + 11, 2);
        int minute = digits(buf, off + 14, 2);
        int second = 0;
        int nano = 0;
        if (len == 16) {
            if ((year | month | day | hour | minute) < 0) {
                return null;
            }
            return LocalDateTime.of(year, month, day, hour, minute, 0, 0);
        }
        if (len < 19 || buf[off + 16] != ':') {
            return null;
        }
        second = digits(buf, off + 17, 2);
        if (len > 19) {
            if (buf[off + 19] != '.' || len == 20 || len > 29) {
                return null;
            }
            int fracLen = len - 20;
            int frac = digits(buf, off + 20, fracLen);
            if (frac < 0) {
                return null;
            }
            int scale = 1;
            for (int i = fracLen; i < 9; i++) {
                scale *= 10;
            }
            nano = frac * scale;
        }
        if ((year | month | day | hour | minute | second) < 0) {
            return null;
        }
        return LocalDateTime.of(year, month, day, hour, minute, second, nano);
    }

    private static int digits(char[] buf, int off, int count) {
        int value = 0;
        for (int i = 0; i < count; i++) {
            int digit = buf[off + i] - '0';
            if (digit < 0 || digit > 9) {
                return -1;
            }
            value = value * 10 + digit;
        }
        return value;
    }

    static void verify(CouponClaimMessage request, CouponClaimMessage saved) {
        if (request == null || saved == null) {
            throw new DataIntegrityViolationException("Missing coupon snapshot");
        }
        verify(request, wallet(saved));
        if (!Objects.equals(request.getCreateTime(), saved.getCreateTime())
                || !Objects.equals(request.getExpireTime(), saved.getExpireTime())
                || request.tracksReservation() != saved.tracksReservation()) {
            throw new DataIntegrityViolationException("Coupon issue identity conflict");
        }
    }

    static void verify(CouponClaimMessage message, UserCoupon wallet) {
        if (wallet == null || !Objects.equals(message.getId(), wallet.getId())
                || !Objects.equals(message.getTemplateId(), wallet.getTemplateId())
                || !Objects.equals(message.getUserId(), wallet.getUserId())
                || !Objects.equals(message.getMerchantId(), wallet.getMerchantId())
                || !Objects.equals(message.getType(), wallet.getType())
                || !Objects.equals(message.getCouponName(), wallet.getCouponName())
                || !Objects.equals(message.getProductCode(), wallet.getProductCode())
                || !Objects.equals(Objects.requireNonNullElse(message.getTarget(), CouponEnums.TARGET_ALL), wallet.getTarget())
                || !sameAmount(message.getDiscountValue(), wallet.getDiscountValue())
                || !sameAmount(message.getMaxDiscountAmount(), wallet.getMaxDiscountAmount())
                || !sameAmount(message.getThreshold(), wallet.getThreshold())
                || !sameTime(message.getExpireTime(), wallet.getExpireTime())
                || !sameTime(message.getCreateTime(), wallet.getCreateTime())) {
            throw new DataIntegrityViolationException("Wallet row differs from coupon issuance");
        }
    }

    private static boolean sameTime(LocalDateTime expected, LocalDateTime actual) {
        if (expected == null || actual == null) {
            return false;
        }
        return actual.equals(expected) || actual.equals(expected.withNano(0))
                || expected.getNano() >= 500_000_000 && actual.equals(expected.withNano(0).plusSeconds(1));
    }

    private static boolean sameAmount(BigDecimal expected, BigDecimal actual) {
        return expected == null ? actual == null : actual != null && expected.compareTo(actual) == 0;
    }

    static UserCoupon wallet(CouponClaimMessage m) {
        UserCoupon coupon = new UserCoupon();
        coupon.setId(m.getId());
        coupon.setUserId(m.getUserId());
        coupon.setTemplateId(m.getTemplateId());
        coupon.setMerchantId(m.getMerchantId());
        coupon.setCouponName(m.getCouponName());
        coupon.setType(m.getType());
        coupon.setDiscountValue(m.getDiscountValue());
        coupon.setMaxDiscountAmount(m.getMaxDiscountAmount());
        coupon.setThreshold(m.getThreshold());
        coupon.setTarget(Objects.requireNonNullElse(m.getTarget(), CouponEnums.TARGET_ALL));
        coupon.setProductCode(m.getProductCode());
        coupon.setStatus(CouponEnums.COUPON_UNUSED);
        coupon.setExpireTime(m.getExpireTime());
        coupon.setCreateTime(m.getCreateTime());
        coupon.setUpdateTime(m.getCreateTime());
        return coupon;
    }
}
