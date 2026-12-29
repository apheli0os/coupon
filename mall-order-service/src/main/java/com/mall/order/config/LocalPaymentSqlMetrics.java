package com.mall.order.config;

import com.mall.order.domain.dto.LocalPayment.Delivery;
import com.mall.order.mapper.LocalPaymentMapper;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.ibatis.executor.statement.StatementHandler;
import org.apache.ibatis.plugin.Interceptor;
import org.apache.ibatis.plugin.Intercepts;
import org.apache.ibatis.plugin.Invocation;
import org.apache.ibatis.plugin.Signature;
import org.apache.ibatis.session.Configuration;
import org.apache.ibatis.session.ResultHandler;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;

import java.sql.Statement;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

@Component
@Profile("!sharding")
@ConditionalOnProperty(name = "mall.order.db-observation.enabled", havingValue = "true")
@Intercepts(@Signature(type = StatementHandler.class, method = "query", args = {Statement.class, ResultHandler.class}))
public class LocalPaymentSqlMetrics implements Interceptor {

    private static final String READS = "mall.order.payment.sql.reads";
    private static final String ELIGIBILITY_READS = "mall.order.payment.capture.eligibility_reads";
    private final Map<String, Counter> reads;

    public LocalPaymentSqlMetrics(MeterRegistry registry) {
        var counters = new HashMap<>(registerReads(registry));
        counters.putAll(registerEligibilityReads(registry));
        reads = Map.copyOf(counters);
    }

    private static Map<String, Counter> registerEligibilityReads(MeterRegistry registry) {
        try {
            var configuration = new Configuration();
            configuration.addMapper(LocalPaymentMapper.class);
            var statement = configuration.getMappedStatement(LocalPaymentMapper.class.getName() + ".canCaptureBatch");
            var statements = new ArrayList<String>(15);
            var sample = new Delivery(1L, "order");
            for (int size = 2; size <= 16; size++) {
                var arguments = Map.of("orders", Collections.nCopies(size, sample), "expectedCount", size);
                statements.add(statement.getBoundSql(arguments).getSql());
            }
            Counter counter = registry.counter(ELIGIBILITY_READS);
            var counters = new HashMap<String, Counter>();
            statements.forEach(sql -> counters.put(sql, counter));
            return Map.copyOf(counters);
        } catch (RuntimeException ignored) {
            return Map.of();
        }
    }

    private static Map<String, Counter> registerReads(MeterRegistry registry) {
        try {
            Counter combined = registry.counter(READS, "path", "combined");
            return Map.of(
                    jdbcSql(LocalPaymentMapper.CHANNEL + LocalPaymentMapper.OWNED), registry.counter(READS, "path", "charge"),
                    jdbcSql(LocalPaymentMapper.MERCHANT + LocalPaymentMapper.OWNED), registry.counter(READS, "path", "ledger"),
                    jdbcSql(LocalPaymentMapper.CONFIRMATION), combined,
                    jdbcSql(LocalPaymentMapper.DETAIL), combined);
        } catch (RuntimeException ignored) {
            return Map.of();
        }
    }

    @Override
    public Object plugin(Object target) {
        if (reads.isEmpty() || !(target instanceof StatementHandler)) {
            return target;
        }
        return Interceptor.super.plugin(target);
    }

    @Override
    public Object intercept(Invocation invocation) throws Throwable {
        try {
            StatementHandler handler = (StatementHandler) invocation.getTarget();
            Counter counter = reads.get(handler.getBoundSql().getSql());
            if (counter != null) {
                counter.increment();
            }
        } catch (RuntimeException ignored) {
        }
        return invocation.proceed();
    }

    private static String jdbcSql(String sql) {
        return sql.replace("#{userId}", "?").replace("#{orderId}", "?");
    }
}
