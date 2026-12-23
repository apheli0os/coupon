package com.mall.common.config;

public record LocalAdmissionLimit(boolean concurrent, int count) {

    private static final int DEFAULT_CONCURRENCY = 128;

    public LocalAdmissionLimit {
        if (count < 1) {
            throw new IllegalArgumentException("An admission limit must be positive");
        }
    }

    public static LocalAdmissionLimit resolve(String propertyPrefix, Integer maxConcurrent, Integer qps) {
        if (maxConcurrent != null && maxConcurrent < 0) {
            throw new IllegalArgumentException(propertyPrefix + "-max-concurrent must be nonnegative");
        }
        if (qps != null && qps < 0) {
            throw new IllegalArgumentException(propertyPrefix + "-qps must be nonnegative");
        }
        if (maxConcurrent != null && maxConcurrent > 0) {
            return new LocalAdmissionLimit(true, maxConcurrent);
        }
        if (qps == null && maxConcurrent == null) {
            return new LocalAdmissionLimit(true, DEFAULT_CONCURRENCY);
        }
        if (qps == null || qps == 0) {
            throw new IllegalArgumentException(propertyPrefix + "-qps must be positive in QPS mode");
        }
        return new LocalAdmissionLimit(false, qps);
    }
}
