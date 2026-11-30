package com.mall.common.config;

import com.mall.common.constants.CommonConstant;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.env.Environment;
import org.springframework.stereotype.Component;
import org.springframework.util.StringUtils;

@Component
public final class InternalServiceKey {
    private final String value;

    public InternalServiceKey(@Value("${mall.internal.key:}") String configured, Environment environment) {
        if (StringUtils.hasText(configured) && !CommonConstant.DEFAULT_INTERNAL_KEY.equals(configured.trim())) {
            value = configured;
        } else if (ExplicitDemoProfile.active(environment.getActiveProfiles())) {
            value = CommonConstant.DEFAULT_INTERNAL_KEY;
        } else {
            throw new IllegalStateException("Configure a private MALL_INTERNAL_KEY for this deployment");
        }
    }

    public String value() {
        return value;
    }
}
