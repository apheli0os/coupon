package com.mall.order.mapper;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import org.apache.ibatis.mapping.SqlSource;
import org.apache.ibatis.scripting.xmltags.XMLLanguageDriver;
import org.apache.ibatis.session.Configuration;

import java.util.List;
import java.util.Map;
import java.util.StringJoiner;

public final class OrderBatchLanguageDriver extends XMLLanguageDriver {
    @Override
    public SqlSource createSqlSource(Configuration configuration, String script, Class<?> parameterType) {
        int marker = script.indexOf("VALUES");
        if (marker < 0 || !script.contains("#{order.")) {
            throw new IllegalArgumentException("Expected a single bound order row");
        }
        int values = marker + "VALUES".length();
        String prefix = script.substring(0, values);
        String row = script.substring(values).strip();
        Cache<Integer, SqlSource> plans = Caffeine.newBuilder()
                .maximumWeight(2048)
                .weigher((Integer count, SqlSource plan) -> count)
                .build();
        return parameters -> {
            var orders = (List<?>) ((Map<?, ?>) parameters).get("orders");
            if (orders.isEmpty()) {
                throw new IllegalArgumentException("An order insert requires at least one row");
            }
            SqlSource plan = plans.get(orders.size(), count -> {
                var sql = new StringJoiner(", ", prefix + " ", "");
                for (int i = 0; i < count; i++) {
                    sql.add(row.replace("#{order.", "#{orders[" + i + "]."));
                }
                return super.createSqlSource(configuration, sql.toString(), parameterType);
            });
            return plan.getBoundSql(parameters);
        };
    }
}
