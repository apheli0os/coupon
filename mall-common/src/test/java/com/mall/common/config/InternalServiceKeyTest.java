package com.mall.common.config;

import com.mall.common.constants.CommonConstant;
import org.junit.jupiter.api.Test;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.core.env.SystemEnvironmentPropertySource;
import org.springframework.mock.env.MockEnvironment;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class InternalServiceKeyTest {
    @Test
    void onlyPureDemoProfilesMayUseThePublishedKey() {
        var env = new MockEnvironment();
        for (String[] profiles : new String[][] { {}, {"prod"}, {"ha"}, {"sharding"}, {"local", "prod"} }) {
            env.setActiveProfiles(profiles);
            assertThrows(IllegalStateException.class, () -> new InternalServiceKey("", env));
            assertThrows(IllegalStateException.class, () -> new InternalServiceKey(CommonConstant.DEFAULT_INTERNAL_KEY, env));
        }
        env.setActiveProfiles("dev", "local");
        assertEquals(CommonConstant.DEFAULT_INTERNAL_KEY, new InternalServiceKey("", env).value());
    }

    @Test
    void privateEnvironmentValueBindsToTheServiceProperty() {
        try (var context = new AnnotationConfigApplicationContext()) {
            context.getEnvironment().setActiveProfiles("ha");
            String key = java.util.UUID.randomUUID().toString();
            context.getEnvironment().getPropertySources().addFirst(
                    new SystemEnvironmentPropertySource("deployment", Map.of("MALL_INTERNAL_KEY", key)));
            context.register(InternalServiceKey.class);
            context.refresh();
            assertEquals(key, context.getBean(InternalServiceKey.class).value());
        }
    }
}
