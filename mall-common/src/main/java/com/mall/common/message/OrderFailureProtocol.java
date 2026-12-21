package com.mall.common.message;

import com.mall.common.constants.CommonConstant;

public final class OrderFailureProtocol {
    public static final String NAME = "mall-order-record-failure";
    public static final String RETRY_TOPIC = CommonConstant.MQ_TOPIC_DURABLE_ORDER + ".retry";
    public static final String RETRY_DLQ = RETRY_TOPIC + ".DLQ";

    private OrderFailureProtocol() {}

    public static byte[] encode(boolean recordFailure) {
        return new byte[] {(byte) (recordFailure ? 1 : 0)};
    }

    public static boolean isRecordFailure(byte[] value) {
        return value != null && value.length == 1 && value[0] == 1;
    }
}
