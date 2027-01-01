package com.mall.common.cache;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.stereotype.Component;

import java.util.EnumMap;

@Component
public final class CacheReadMetrics {
    public enum Outcome {
        LOCAL("local"), COALESCED("coalesced"), REMOTE("redis"), DATABASE("database"),
        EMPTY("empty"), READ_ERROR("read_error"), WRITE_ERROR("write_error"), DATABASE_ERROR("database_error"),
        STALE_FILL("stale_fill"), EVICTION_ERROR("eviction_error"), EVICTION_OMITTED("eviction_omitted"),
        LARGE("large"), INVALID("invalid"), FALLBACK("fallback"), FALLBACK_BUSY("fallback_busy"), DIRECT("direct");

        private final String label;

        Outcome(String label) {
            this.label = label;
        }
    }

    private final EnumMap<Outcome, Counter> lookup;
    private final EnumMap<Outcome, Counter> wallet;

    public CacheReadMetrics(MeterRegistry registry) {
        lookup = counters(registry, "detail");
        wallet = counters(registry, "wallet");
    }

    private static EnumMap<Outcome, Counter> counters(MeterRegistry registry, String cache) {
        var counters = new EnumMap<Outcome, Counter>(Outcome.class);
        for (var outcome : Outcome.values()) {
            counters.put(outcome, registry.counter("mall.cache.events", "cache", cache, "outcome", outcome.label));
        }
        return counters;
    }

    public void detail(Outcome event) {
        lookup.get(event).increment();
    }

    public void wallet(Outcome event) {
        wallet.get(event).increment();
    }

    public void wallet(Outcome event, long count) {
        if (count > 0) {
            wallet.get(event).increment(count);
        }
    }
}
