package com.mall.coupon.service.impl;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Supplier;

final class CouponTemplateGate {
    private final Map<Long, Slot> slots = new HashMap<>();

    void run(long template, Runnable action) {
        call(template, () -> {
            action.run();
            return null;
        });
    }

    <T> T call(long template, Supplier<T> action) {
        Slot slot = acquire(template);
        try {
            slot.lock.lock();
            try {
                return action.get();
            } finally {
                slot.lock.unlock();
            }
        } finally {
            release(template, slot);
        }
    }

    private synchronized Slot acquire(long template) {
        Slot slot = slots.computeIfAbsent(template, ignored -> new Slot());
        slot.users++;
        return slot;
    }

    private synchronized void release(long template, Slot slot) {
        slot.users--;
        if (slot.users == 0) {
            slots.remove(template, slot);
        }
    }

    private static final class Slot {
        private final ReentrantLock lock = new ReentrantLock(true);
        private int users;
    }
}
