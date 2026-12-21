package com.mall.common.message;

import com.mall.common.constants.CommonConstant;

public record PurchaseGroups(boolean peer) {

    public String orders() {
        return group(CommonConstant.MQ_GROUP_DURABLE_ORDER);
    }

    public String sales() {
        return group(CommonConstant.MQ_GROUP_SECKILL_SOLD);
    }

    public String[] creationTopics() {
        return peer ? new String[]{CommonConstant.MQ_TOPIC_DURABLE_CREATED}
                : new String[]{CommonConstant.MQ_TOPIC_SECKILL_ORDER_CREATED, CommonConstant.MQ_TOPIC_DURABLE_CREATED};
    }

    private String group(String primary) {
        return peer ? primary + "-peer" : primary;
    }
}
