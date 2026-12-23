package com.mall.coupon.service.impl;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Supplier;

final class CouponTemplateGate {
    private final Map<Object, Slot> slots = new HashMap<>();

    private record BucketKey(long template, int bucket) { }

    void run(long template, Runnable action) {
        call(template, () -> {
            action.run();
            return null;
        });
    }

    <T> T call(long template, Supplier<T> action) {
        return callKey(template, action);
    }

    <T> T callBucket(long template, int bucket, Supplier<T> action) {
        return callKey(new BucketKey(template, bucket), action);
    }

    private <T> T callKey(Object key, Supplier<T> action) {
        Slot slot = acquire(key);
        try {
            slot.lock.lock();
            try {
                return action.get();
            } finally {
                slot.lock.unlock();
            }
        } finally {
            release(key, slot);
        }
    }

    private synchronized Slot acquire(Object key) {
        Slot slot = slots.computeIfAbsent(key, ignored -> new Slot());
        slot.users++;
        return slot;
    }

    private synchronized void release(Object key, Slot slot) {
        slot.users--;
        if (slot.users == 0) {
            slots.remove(key, slot);
        }
    }

    private static final class Slot {
        private final ReentrantLock lock = new ReentrantLock(true);
        private int users;
    }
}
