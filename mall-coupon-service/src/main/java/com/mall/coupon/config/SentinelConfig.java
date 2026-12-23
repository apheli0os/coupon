package com.mall.coupon.config;

import com.alibaba.csp.sentinel.slots.block.RuleConstant;
import com.alibaba.csp.sentinel.slots.block.flow.FlowRule;
import com.alibaba.csp.sentinel.slots.block.flow.FlowRuleManager;
import com.mall.common.config.LocalAdmissionLimit;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.annotation.PostConstruct;
import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Configuration;

import java.util.List;

@Configuration
@RequiredArgsConstructor
@ConditionalOnProperty(name = "sentinel.nacos.enabled", havingValue = "false", matchIfMissing = true)
public class SentinelConfig {

    private static final String PROPERTY_PREFIX = "mall.sentinel.coupon-claim";
    private static final String RESOURCE_NAME = "couponClaim";

    private final MeterRegistry registry;

    @Value("${mall.sentinel.coupon-claim-qps:#{null}}")
    private Integer claimQps;

    @Value("${mall.sentinel.coupon-claim-max-concurrent:#{null}}")
    private Integer maxConcurrent;

    @PostConstruct
    public void initFlowRules() {
        LocalAdmissionLimit limit = LocalAdmissionLimit.resolve(PROPERTY_PREFIX, maxConcurrent, claimQps);
        FlowRule rule = new FlowRule(RESOURCE_NAME);
        rule.setCount(limit.count());
        rule.setGrade(limit.concurrent() ? RuleConstant.FLOW_GRADE_THREAD : RuleConstant.FLOW_GRADE_QPS);
        rule.setLimitApp("default");
        FlowRuleManager.loadRules(List.of(rule));
        registry.gauge("mall.coupon.claim.local.limit", this,
                config -> sampleLimit(RESOURCE_NAME, RuleConstant.FLOW_GRADE_QPS));
        registry.gauge("mall.coupon.claim.local.concurrency", this,
                config -> sampleLimit(RESOURCE_NAME, RuleConstant.FLOW_GRADE_THREAD));
    }

    private static double sampleLimit(String resource, int expectedGrade) {
        FlowRule matched = null;
        for (FlowRule rule : FlowRuleManager.getRules()) {
            if (rule == null || !resource.equals(rule.getResource())) {
                continue;
            }
            if (matched != null) {
                return Double.NaN;
            }
            matched = rule;
        }
        if (matched == null) {
            return Double.NaN;
        }
        double count = matched.getCount();
        int grade = matched.getGrade();
        if (!Double.isFinite(count) || count <= 0) {
            return Double.NaN;
        }
        if (grade != RuleConstant.FLOW_GRADE_THREAD && grade != RuleConstant.FLOW_GRADE_QPS) {
            return Double.NaN;
        }
        return grade == expectedGrade ? count : 0.0;
    }
}
