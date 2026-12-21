package com.mall.gateway.filter;

import java.util.Locale;

final class BacklogAdmission {
    enum Mode {
        STRICT, SHADOW, PROGRESSIVE;

        static Mode parse(String mode) {
            return valueOf(mode.trim().toUpperCase(Locale.ROOT));
        }
    }

    enum Step { COLD, OPEN, LIMITED, PROBE, PAUSED }

    record State(Step step, long orderLag, long salesLag) {
        static final State COLD = new State(Step.COLD, 0, 0);

        State next(KafkaDeliveryMonitor.Snapshot observation, int healthy) {
            if (!observation.covered()) {
                return COLD;
            }
            if (healthy == 3) {
                return new State(Step.OPEN, observation.lag(), observation.salesLag());
            }
            if (step == Step.COLD) {
                return COLD;
            }
            Step next;
            if (observation.ready()) {
                next = healthy == 1 ? Step.PROBE : Step.LIMITED;
            } else if (observation.hardStop() || step == Step.PAUSED) {
                next = Step.PAUSED;
            } else {
                boolean draining = observation.lag() <= orderLag && observation.salesLag() <= salesLag
                        && (observation.lag() < orderLag || observation.salesLag() < salesLag);
                next = step == Step.OPEN || draining ? Step.LIMITED : Step.PROBE;
            }
            return new State(next, observation.lag(), observation.salesLag());
        }
    }

    private final int maxQps;
    private boolean used;
    private long lastPermit;

    BacklogAdmission(int maxQps) {
        if (maxQps < 2 || maxQps > 1_000_000) {
            throw new IllegalArgumentException("Invalid gateway backlog limited QPS");
        }
        this.maxQps = maxQps;
    }

    int limit(Step step) {
        return switch (step) {
            case COLD, PAUSED -> 0;
            case PROBE -> maxQps / 2;
            case LIMITED -> maxQps;
            case OPEN -> -1;
        };
    }

    synchronized boolean tryPermit(Step step, long now) {
        int rate = limit(step);
        if (rate <= 0) {
            return rate < 0;
        }
        long interval = (1_000_000_000L + rate - 1) / rate;
        if (used && now - lastPermit < interval) {
            return false;
        }
        used = true;
        lastPermit = now;
        return true;
    }
}
