package com.mall.order.feign;

import com.mall.common.R;
import org.springframework.cloud.openfeign.FeignClient;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestParam;

@FeignClient(name = "mall-seckill-service", path = "/api/seckill/admissions/internal")
public interface AdmissionFeignClient {
    @PostMapping("/{activityId}/release")
    R<Boolean> release(@PathVariable("activityId") long activityId, @RequestParam("userId") long userId,
            @RequestParam("orderId") String orderId);

    @PostMapping("/{activityId}/release-legacy")
    R<Boolean> releaseLegacy(@PathVariable("activityId") long activityId, @RequestParam("userId") long userId,
                             @RequestParam("orderId") String orderId, @RequestParam("bucket") int bucket);
}
