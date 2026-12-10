package com.mall.order.service;

import com.mall.common.message.OrderQueryResult;
import com.mall.common.message.SeckillOrderMessage;
import com.mall.order.domain.entity.SeckillOrder;

import java.util.List;

public interface OrderService {
    long outstandingStockCountForCutover(long activityId);

    /** 消费 MQ 消息创建订单，依赖唯一索引实现幂等 */
    void createSeckillOrder(SeckillOrderMessage message);

    void createSeckillOrders(List<SeckillOrderMessage> messages);

    void createDurableSeckillOrders(List<SeckillOrderMessage> messages);

    /** 定时扫描超时未支付订单 */
    List<SeckillOrder> findExpiredUnpaid(int limit);

    /** 扫描已取消但尚未归还 Redis 库存的订单 */
    List<SeckillOrder> findPendingStockRestore(int limit);

    SeckillOrder findByActivityAndUser(Long activityId, Long userId);

    SeckillOrder findByOrderId(String orderId);

    /** 带归属人校验的订单查询，防止 IDOR 越权 */
    SeckillOrder findByOrderIdForUser(String orderId, long userId, boolean isAdmin);

    OrderQueryResult queryResult(Long activityId, Long userId, String orderId);

    OrderQueryResult queryByOrderId(String orderId, Long userId);

    boolean exists(String orderId);

    void pay(String orderId, long userId);

    SeckillOrder applyCoupon(String orderId, long userId, Long userCouponId);

    void cancel(String orderId, long userId, boolean isAdmin);

    /** 系统定时关单（无 HTTP 用户上下文，包含库存归还） */
    boolean cancelExpired(SeckillOrder order);

    /** 对已取消订单幂等归还 Redis 库存并回写 stock_restored=1 */
    void restoreStockForCancelledOrder(SeckillOrder order);
}
