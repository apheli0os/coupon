package com.mall.coupon.config;

import com.alibaba.csp.sentinel.slots.block.RuleConstant;
import com.alibaba.csp.sentinel.slots.block.flow.FlowRule;
import com.alibaba.csp.sentinel.slots.block.flow.FlowRuleManager;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class SentinelConfigTest {

    private static final String RESOURCE_NAME = "couponClaim";
    private static final String CONCURRENCY_METRIC = "mall.coupon.claim.local.concurrency";
    private static final String QPS_METRIC = "mall.coupon.claim.local.limit";

    private List<FlowRule> previousRules;

    private final ApplicationContextRunner contextRunner = new ApplicationContextRunner()
            .withUserConfiguration(SentinelConfig.class)
            .withBean(MeterRegistry.class, SimpleMeterRegistry::new);

    @BeforeEach
    void captureRules() {
        previousRules = List.copyOf(FlowRuleManager.getRules());
        FlowRuleManager.loadRules(List.of());
    }

    @AfterEach
    void restoreRules() {
        FlowRuleManager.loadRules(previousRules);
    }

    @Test
    void defaultsToThreadConcurrencyLimit128() {
        contextRunner.run(context -> {
            assertSingleRule(context, RuleConstant.FLOW_GRADE_THREAD, 128.0);
            assertMetrics(context.getBean(MeterRegistry.class), 128.0, 0.0);
        });
    }

    @Test
    void explicitQpsRestoresFixedQpsRule() {
        contextRunner
                .withPropertyValues("mall.sentinel.coupon-claim-qps=200")
                .run(context -> {
                    assertSingleRule(context, RuleConstant.FLOW_GRADE_QPS, 200.0);
                    assertMetrics(context.getBean(MeterRegistry.class), 0.0, 200.0);
                });
    }

    @Test
    void explicitPositiveMaxConcurrentTakesPriorityOverQps() {
        contextRunner
                .withPropertyValues(
                        "mall.sentinel.coupon-claim-max-concurrent=64",
                        "mall.sentinel.coupon-claim-qps=200")
                .run(context -> {
                    assertSingleRule(context, RuleConstant.FLOW_GRADE_THREAD, 64.0);
                    assertMetrics(context.getBean(MeterRegistry.class), 64.0, 0.0);
                });
    }

    @Test
    void zeroMaxConcurrentFallsBackToExplicitQps() {
        contextRunner
                .withPropertyValues(
                        "mall.sentinel.coupon-claim-max-concurrent=0",
                        "mall.sentinel.coupon-claim-qps=150")
                .run(context -> {
                    assertSingleRule(context, RuleConstant.FLOW_GRADE_QPS, 150.0);
                    assertMetrics(context.getBean(MeterRegistry.class), 0.0, 150.0);
                });
    }

    @Test
    void invalidConfigurationsFailWithoutMutatingRules() {
        assertFailsCleanly("mall.sentinel.coupon-claim-max-concurrent=0");
        assertFailsCleanly("mall.sentinel.coupon-claim-max-concurrent=-1");
        assertFailsCleanly("mall.sentinel.coupon-claim-max-concurrent=64", "mall.sentinel.coupon-claim-qps=-10");
        assertFailsCleanly("mall.sentinel.coupon-claim-qps=0");
        assertFailsCleanly("mall.sentinel.coupon-claim-qps=abc");
    }

    @Test
    void metricsReflectLiveRuleReplacementsAndAnomalies() {
        contextRunner.run(context -> {
            MeterRegistry registry = context.getBean(MeterRegistry.class);
            assertMetrics(registry, 128.0, 0.0);

            FlowRuleManager.loadRules(List.of(
                    rule("otherResource", RuleConstant.FLOW_GRADE_THREAD, 5.0),
                    rule(RESOURCE_NAME, RuleConstant.FLOW_GRADE_QPS, 75.0)));
            assertMetrics(registry, 0.0, 75.0);

            FlowRuleManager.loadRules(List.of(
                    rule("otherResource", RuleConstant.FLOW_GRADE_THREAD, 5.0)));
            assertBothNaN(registry);

            FlowRuleManager.loadRules(List.of(
                    rule(RESOURCE_NAME, RuleConstant.FLOW_GRADE_THREAD, 64.0),
                    rule(RESOURCE_NAME, RuleConstant.FLOW_GRADE_QPS, 100.0)));
            assertBothNaN(registry);

            FlowRuleManager.loadRules(List.of(
                    rule(RESOURCE_NAME, RuleConstant.FLOW_GRADE_THREAD, 0.0)));
            assertBothNaN(registry);

            FlowRuleManager.loadRules(List.of(
                    rule(RESOURCE_NAME, 2, 100.0)));
            assertBothNaN(registry);
        });
    }

    private void assertFailsCleanly(String... propertyValues) {
        contextRunner
                .withPropertyValues(propertyValues)
                .run(context -> {
                    assertThat(context).hasFailed();
                    assertThat(FlowRuleManager.getRules()).isEmpty();
                });
    }

    private static void assertSingleRule(
            org.springframework.boot.test.context.assertj.AssertableApplicationContext context,
            int expectedGrade,
            double expectedCount) {
        assertThat(context).hasNotFailed();
        List<FlowRule> rules = FlowRuleManager.getRules();
        assertThat(rules).hasSize(1);
        FlowRule rule = rules.get(0);
        assertThat(rule.getResource()).isEqualTo(RESOURCE_NAME);
        assertThat(rule.getGrade()).isEqualTo(expectedGrade);
        assertThat(rule.getCount()).isEqualTo(expectedCount);
        assertThat(rule.getLimitApp()).isEqualTo("default");
    }

    private static void assertMetrics(MeterRegistry registry, double expectedConcurrency, double expectedQps) {
        assertThat(registry.get(CONCURRENCY_METRIC).gauge().value()).isEqualTo(expectedConcurrency);
        assertThat(registry.get(QPS_METRIC).gauge().value()).isEqualTo(expectedQps);
    }

    private static void assertBothNaN(MeterRegistry registry) {
        assertThat(registry.get(CONCURRENCY_METRIC).gauge().value()).isNaN();
        assertThat(registry.get(QPS_METRIC).gauge().value()).isNaN();
    }

    private static FlowRule rule(String resource, int grade, double count) {
        FlowRule flowRule = new FlowRule(resource);
        flowRule.setGrade(grade);
        flowRule.setCount(count);
        flowRule.setLimitApp("default");
        return flowRule;
    }
}
