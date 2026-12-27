package com.mall.common.trace;

import org.junit.jupiter.api.Test;
import org.springframework.util.StringUtils;

import java.util.List;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TraceIdSupportTest {
    private static final Pattern ORIGINAL = Pattern.compile("^[a-zA-Z0-9_-]{1,64}$");

    @Test
    void matchesOriginalPolicyForEveryUtf16CodeUnit() {
        for (int code = 0; code <= Character.MAX_VALUE; code++) {
            char value = (char) code;
            check("a" + value + "Z");
            check(value + "-9" + value);
        }
    }

    private void check(String id) {
        boolean expected = StringUtils.hasText(id) && ORIGINAL.matcher(id.trim()).matches();
        assertEquals(expected, TraceIdSupport.isValid(id), () -> "Input " + id.chars().boxed().toList());
        if (expected) {
            assertEquals(id.trim(), TraceIdSupport.normalizeOrCreate(id));
        }
    }

    @Test
    void preservesTrimAndLengthBoundsAndReplacesUntrustedValues() {
        String maximum = "Az_1-b2C".repeat(8);
        assertSame(maximum, TraceIdSupport.normalizeOrCreate(maximum));
        assertEquals(maximum, TraceIdSupport.normalizeOrCreate("\t " + maximum + "\r\n"));
        assertTrue(TraceIdSupport.isValid("0"));
        assertFalse(TraceIdSupport.isValid(null));
        assertTrue(TraceIdSupport.isValid(TraceIdSupport.normalizeOrCreate(null)));
        for (String id : List.of("", "   ", "a\r\nb", "a b", maximum + "0", "a/b", "a😀")) {
            assertFalse(TraceIdSupport.isValid(id));
            assertTrue(TraceIdSupport.normalizeOrCreate(id).matches("[0-9a-f]{32}"));
        }
    }
}
