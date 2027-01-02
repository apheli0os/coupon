package com.mall.gateway.filter;

import java.util.Locale;

final class BacklogAdmission {
    enum Mode {
        STRICT, SHADOW, PROGRESSIVE;

        static Mode parse(String mode) {
            return valueOf(mode.trim().toUpperCase(Locale.ROOT));
        }
    }

    enum SalesPolicy {
        ENFORCE, OBSERVE;

        static SalesPolicy parse(String policy) {
            if (policy == null) {
                throw new IllegalArgumentException("Invalid gateway backlog sales policy");
            }
            return valueOf(policy.trim().toUpperCase(Locale.ROOT));
        }
    }

    enum Step { COLD, OPEN, LIMITED, PROBE, PAUSED }

    record State(Step step, long orderLag, long salesLag) {
        static final State COLD = new State(Step.COLD, 0, 0);

        State next(KafkaDeliveryMonitor.Snapshot observation, int healthy) {
            return next(observation, healthy, SalesPolicy.ENFORCE);
        }

        State next(KafkaDeliveryMonitor.Snapshot observation, int healthy, SalesPolicy salesPolicy) {
            boolean enforceSales = salesPolicy == SalesPolicy.ENFORCE;
            if (!observation.covered() || observation.lag() < 0 || enforceSales && observation.salesLag() < 0) {
                return COLD;
            }
            long trackedSalesLag = enforceSales ? observation.salesLag() : 0;
            if (observation.ready() && !observation.hardStop()) {
                if (healthy == 3) {
                    return new State(Step.OPEN, observation.lag(), trackedSalesLag);
                }
                if (step == Step.COLD) {
                    return COLD;
                }
                Step next = healthy == 1 ? Step.PROBE : Step.LIMITED;
                return new State(next, observation.lag(), trackedSalesLag);
            }
            if (step == Step.COLD) {
                return COLD;
            }
            if (observation.hardStop() || step == Step.PAUSED) {
                return new State(Step.PAUSED, observation.lag(), trackedSalesLag);
            }
            boolean draining = enforceSales
                    ? observation.lag() <= orderLag && observation.salesLag() <= salesLag
                            && (observation.lag() < orderLag || observation.salesLag() < salesLag)
                    : observation.lag() < orderLag;
            Step next = step == Step.OPEN || draining ? Step.LIMITED : Step.PROBE;
            return new State(next, observation.lag(), trackedSalesLag);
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
