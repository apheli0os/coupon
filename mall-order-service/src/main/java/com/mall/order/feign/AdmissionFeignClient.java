package com.mall.order.feign;

import com.mall.common.R;
import com.mall.common.message.AdmissionOwner;
import com.mall.common.message.LegacyStockReturn;
import org.springframework.cloud.openfeign.FeignClient;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestParam;

import java.util.List;

@FeignClient(name = "mall-seckill-service", path = "/api/seckill/admissions/internal")
public interface AdmissionFeignClient {
    @PostMapping("/owners")
    R<List<AdmissionOwner>> owners(@RequestBody List<String> orders);

    @PostMapping("/{activityId}/release-batch")
    R<List<String>> releaseBatch(@PathVariable("activityId") long activityId, @RequestBody List<AdmissionOwner> orders);

    @PostMapping("/{activityId}/release-legacy-batch")
    R<List<String>> releaseLegacyBatch(@PathVariable("activityId") long activityId, @RequestBody List<LegacyStockReturn> orders);

    @PostMapping("/{activityId}/release")
    R<Boolean> release(@PathVariable("activityId") long activityId, @RequestParam("userId") long userId,
            @RequestParam("orderId") String orderId);

    @PostMapping("/{activityId}/release-legacy")
    R<Boolean> releaseLegacy(@PathVariable("activityId") long activityId, @RequestParam("userId") long userId,
                             @RequestParam("orderId") String orderId, @RequestParam("bucket") int bucket);
}
