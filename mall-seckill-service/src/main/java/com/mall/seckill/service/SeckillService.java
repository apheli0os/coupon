package com.mall.seckill.service;

import com.mall.seckill.domain.vo.SeckillResultVO;
import com.mall.seckill.domain.vo.SeckillReceipt;

import java.util.function.Supplier;

public interface SeckillService {

    /** 抢购：Redis Lua 预占资格 + MQ 异步下单，返回订单号 */
    String seckill(Long activityId);

    String seckill(Long activityId, String requestId);

    SeckillReceipt purchase(Long activityId, String requestId);

    String findReceipt(Long activityId, String requestId);

    SeckillReceipt lookupReceipt(Long activityId, String requestId);

    /** 轮询抢购结果 */
    SeckillResultVO result(Long activityId, String orderId);

    Supplier<SeckillResultVO> prepareResult(Long activityId, String orderId);
}
