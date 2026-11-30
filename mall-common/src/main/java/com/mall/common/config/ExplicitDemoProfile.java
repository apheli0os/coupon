package com.mall.common.config;

import org.springframework.context.annotation.Condition;
import org.springframework.context.annotation.ConditionContext;
import org.springframework.core.type.AnnotatedTypeMetadata;

import java.util.Arrays;

public final class ExplicitDemoProfile implements Condition {
    public static boolean active(String[] profiles) {
        return profiles.length > 0 && Arrays.stream(profiles).allMatch(p -> "dev".equals(p) || "local".equals(p));
    }

    @Override
    public boolean matches(ConditionContext context, AnnotatedTypeMetadata metadata) {
        return active(context.getEnvironment().getActiveProfiles());
    }
}
