package com.mall.seckill.service;

public final class AdmissionQueueProbe {
    private AdmissionQueueProbe() { }

    public static int queued(AdmissionInventory inventory, long activityId) {
        return inventory.queuedCount(activityId);
    }
}
