package com.mall.common.message;

public record KafkaDurableReceiptView(
        String orderId,
        String state,
        long admissionEpoch,
        int allocationSlot,
        int allocationVersion,
        Integer partition,
        Long offset,
        String quarantineReason) { }
