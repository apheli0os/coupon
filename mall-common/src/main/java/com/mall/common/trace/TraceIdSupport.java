package com.mall.common.trace;

import com.mall.common.constants.CommonConstant;
import org.slf4j.MDC;

import java.util.UUID;

public final class TraceIdSupport {

    private static final int MAX_LENGTH = 64;

    private TraceIdSupport() {
    }

    public static String currentOrNew() {
        return normalizeOrCreate(MDC.get(CommonConstant.MDC_TRACE_ID));
    }

    public static boolean isValid(String candidate) {
        return normalized(candidate) != null;
    }

    private static String normalized(String candidate) {
        if (candidate == null) {
            return null;
        }
        String value = candidate.trim();
        if (value.isEmpty() || value.length() > MAX_LENGTH) {
            return null;
        }
        for (int i = 0; i < value.length(); i++) {
            char ch = value.charAt(i);
            if (!allowed(ch)) {
                return null;
            }
        }
        return value;
    }

    private static boolean allowed(char ch) {
        return ch >= 'a' && ch <= 'z' || ch >= 'A' && ch <= 'Z' || ch >= '0' && ch <= '9' || ch == '_' || ch == '-';
    }

    public static String normalizeOrCreate(String candidate) {
        String value = normalized(candidate);
        if (value != null) {
            return value;
        }
        return UUID.randomUUID().toString().replace("-", "");
    }
}
