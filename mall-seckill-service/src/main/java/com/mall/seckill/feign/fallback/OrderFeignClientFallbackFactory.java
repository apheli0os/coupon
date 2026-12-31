package com.mall.seckill.feign.fallback;

import com.mall.common.R;
import com.mall.common.ResultCode;
import com.mall.common.message.KafkaDurableReceiptView;
import com.mall.common.message.OrderQueryResult;
import com.mall.common.message.SeckillOrderMessage;
import com.mall.seckill.feign.OrderFeignClient;
import lombok.extern.slf4j.Slf4j;
import org.springframework.cloud.openfeign.FallbackFactory;
import org.springframework.stereotype.Component;

@Slf4j
@Component
public class OrderFeignClientFallbackFactory implements FallbackFactory<OrderFeignClient> {

    @Override
    public OrderFeignClient create(Throwable cause) {
        return new OrderFeignClient() {
            @Override
            public R<Long> outstandingStockCountForCutover(long id) {
                return R.fail(ResultCode.SYSTEM_ERROR);
            }

            @Override
            public R<OrderQueryResult> findByActivity(Long activityId, Long userId, String orderId) {
                log.warn("订单查询降级 activityId={} userId={} cause={}", activityId, userId, cause.getMessage());
                return R.fail(ResultCode.SYSTEM_ERROR);
            }

            @Override
            public R<KafkaDurableReceiptView> findKafkaDurableReceipt(Long activityId, Long userId, String requestKey) {
                return R.fail(ResultCode.SYSTEM_ERROR);
            }

            @Override
            public R<Boolean> readyToClose(long id, long sequence, long outstanding) {
                return R.fail(ResultCode.SYSTEM_ERROR);
            }

            @Override
            public R<Boolean> stockReturned(SeckillOrderMessage event) {
                return R.fail(ResultCode.SYSTEM_ERROR);
            }

            @Override
            public R<Integer> kafkaDurableRecordCount(long id) {
                return R.fail(ResultCode.SYSTEM_ERROR);
            }
        };
    }
}
