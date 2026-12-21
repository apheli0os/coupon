package com.mall.order.config;

import com.mall.order.service.OrderDbConnectionMetrics;
import com.mall.order.service.OrderDbContext;
import com.zaxxer.hikari.HikariDataSource;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.beans.BeansException;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.config.BeanPostProcessor;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;
import org.springframework.core.env.Environment;

import javax.sql.DataSource;

@Configuration
@ConditionalOnProperty(name = "mall.order.db-observation.enabled", havingValue = "true")
public class OrderDbObservationConfig {

    @Bean
    public OrderDbConnectionMetrics orderDbConnectionMetrics(MeterRegistry registry) {
        return new OrderDbConnectionMetrics(registry);
    }

    @Bean
    @Profile("!sharding")
    public OrderDbContext orderDbContext() {
        return new OrderDbContext();
    }

    @Bean
    @Profile("!sharding")
    public OrderDbCategoryAspect orderDbCategoryAspect(OrderDbContext context) {
        return new OrderDbCategoryAspect(context);
    }

    @Bean
    public static BeanPostProcessor orderDbDataSourcePostProcessor(
            ObjectProvider<OrderDbContext> contextProvider,
            ObjectProvider<OrderDbConnectionMetrics> metricsProvider,
            Environment environment) {
        return new BeanPostProcessor() {
            @Override
            public Object postProcessAfterInitialization(Object bean, String beanName) throws BeansException {
                if (!(bean instanceof DataSource) || bean instanceof ObservedOrderDataSource) {
                    return bean;
                }
                OrderDbConnectionMetrics metrics = metricsProvider.getIfAvailable();
                if (metrics == null) {
                    return bean;
                }
                OrderDbContext context = contextProvider.getIfAvailable();
                if (context != null && bean instanceof HikariDataSource hikari && !environment.matchesProfiles("sharding")) {
                    metrics.markActive();
                    return new ObservedOrderDataSource(hikari, context, metrics);
                }
                return bean;
            }
        };
    }
}
