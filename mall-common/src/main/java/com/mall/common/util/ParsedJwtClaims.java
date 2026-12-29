package com.mall.common.util;

import io.jsonwebtoken.Claims;

import java.util.AbstractMap;
import java.util.Collections;
import java.util.Date;
import java.util.Map;
import java.util.Set;

final class ParsedJwtClaims extends AbstractMap<String, Object> implements Claims {
    private final Map<String, Object> delegate;

    ParsedJwtClaims(Map<String, Object> delegate) {
        this.delegate = Collections.unmodifiableMap(delegate);
    }

    @Override
    public Set<Entry<String, Object>> entrySet() {
        return delegate.entrySet();
    }

    @Override
    public Object get(Object key) {
        return delegate.get(key);
    }

    @Override
    public boolean containsKey(Object key) {
        return delegate.containsKey(key);
    }

    @Override
    public int size() {
        return delegate.size();
    }

    @Override
    public String getIssuer() {
        return getString(Claims.ISSUER);
    }

    @Override
    public String getSubject() {
        return getString(Claims.SUBJECT);
    }

    @Override
    public Set<String> getAudience() {
        Object value = delegate.get(Claims.AUDIENCE);
        if (value == null) {
            return null;
        }
        if (value instanceof String single) {
            return Collections.singleton(single);
        }
        return null;
    }

    @Override
    public Date getExpiration() {
        return getDate(Claims.EXPIRATION);
    }

    @Override
    public Date getNotBefore() {
        return getDate(Claims.NOT_BEFORE);
    }

    @Override
    public Date getIssuedAt() {
        return getDate(Claims.ISSUED_AT);
    }

    @Override
    public String getId() {
        return getString(Claims.ID);
    }

    @Override
    public <T> T get(String claimName, Class<T> requiredType) {
        Object value = delegate.get(claimName);
        if (value == null) {
            return null;
        }
        if (requiredType == Date.class) {
            Date date = toDate(value);
            if (date != null) {
                return requiredType.cast(date);
            }
        }
        if (requiredType.isInstance(value)) {
            return requiredType.cast(value);
        }
        if (requiredType == Long.class && value instanceof Number number) {
            return requiredType.cast(number.longValue());
        }
        if (requiredType == Integer.class && value instanceof Number number) {
            return requiredType.cast(number.intValue());
        }
        throw new io.jsonwebtoken.RequiredTypeException(
                "Expected value of type " + requiredType.getName() + " for claim '" + claimName + "'");
    }

    private String getString(String name) {
        Object value = delegate.get(name);
        return value == null ? null : value.toString();
    }

    private Date getDate(String name) {
        return toDate(delegate.get(name));
    }

    private static Date toDate(Object value) {
        if (value instanceof Date date) {
            return new Date(date.getTime());
        }
        if (value instanceof Number number) {
            return new Date(number.longValue() * 1000L);
        }
        return null;
    }
}
