package com.mall.common.message;

import lombok.Data;

import java.io.Serializable;
import java.math.BigDecimal;
import java.time.LocalDateTime;

/**
 * 秒杀抢购成功后投递到 MQ 的消息。
 * Redis 只做「资格预占」，真正的订单落库由订单服务异步完成，实现削峰填谷。
 */
@Data
public class SeckillOrderMessage implements Serializable {

    private static final long serialVersionUID = 1L;
    public static final int DURABLE_STOCK_BUCKET = -1;
    public static final int ORDINARY_STOCK = -2;
    public static final int KAFKA_DURABLE_STOCK_BUCKET = -3;

    private String orderId;
    private Long userId;
    private Long activityId;
    private String productCode;
    private Long merchantId;
    private String productName;
    private BigDecimal seckillPrice;
    private Integer quantity;
    /** 预扣库存命中的桶索引，关单归还库存时需要 */
    private Integer stockBucket;
    private LocalDateTime createTime;
    private Long producerSendMillis;
    private Boolean reservationTracked;
    private Boolean durableAdmission;
    private String originTraceId;
    private String requestKey;
    private String admissionProtocol;
    private Long admissionEpoch;
    private Integer allocationSlot;
    private Integer allocationVersion;
    private Long allocationSeq;
    private String allocationSignature;

    public SeckillOrderMessage copy() {
        var copy = new SeckillOrderMessage();
        copy.orderId = orderId;
        copy.userId = userId;
        copy.activityId = activityId;
        copy.productCode = productCode;
        copy.merchantId = merchantId;
        copy.productName = productName;
        copy.seckillPrice = seckillPrice;
        copy.quantity = quantity;
        copy.stockBucket = stockBucket;
        copy.createTime = createTime;
        copy.producerSendMillis = producerSendMillis;
        copy.reservationTracked = reservationTracked;
        copy.durableAdmission = durableAdmission;
        copy.originTraceId = originTraceId;
        copy.requestKey = requestKey;
        copy.admissionProtocol = admissionProtocol;
        copy.admissionEpoch = admissionEpoch;
        copy.allocationSlot = allocationSlot;
        copy.allocationVersion = allocationVersion;
        copy.allocationSeq = allocationSeq;
        copy.allocationSignature = allocationSignature;
        return copy;
    }
}
