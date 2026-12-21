package com.mall.order.mapper;

import com.mall.common.seckill.KafkaDurableReservationStore;
import org.apache.ibatis.mapping.SqlSource;
import org.apache.ibatis.parsing.GenericTokenParser;
import org.apache.ibatis.scripting.xmltags.XMLLanguageDriver;
import org.apache.ibatis.session.Configuration;

import java.util.List;
import java.util.Map;
import java.util.StringJoiner;
import java.util.concurrent.ConcurrentHashMap;

public final class DurableBatchLanguageDriver extends XMLLanguageDriver {

    @Override
    public SqlSource createSqlSource(Configuration configuration, String script, Class<?> parameterType) {
        if (!script.contains("<rows>") || script.contains("${")) {
            throw new IllegalArgumentException("Expected a parameterized allocation batch");
        }
        var plans = new ConcurrentHashMap<Integer, SqlSource>();
        return parameters -> {
            var rows = (List<?>) ((Map<?, ?>) parameters).get("rows");
            if (rows == null || rows.isEmpty() || rows.size() > KafkaDurableReservationStore.MAX_BATCH_SIZE) {
                throw new IllegalArgumentException("Invalid allocation batch size");
            }
            SqlSource plan = plans.computeIfAbsent(rows.size(), size -> {
                var parser = new GenericTokenParser("<rows>", "</rows>", row -> expand(row, size));
                String sql = parser.parse(script);
                if (sql.contains("<rows>") || sql.contains("</rows>") || sql.contains("#{r.")) {
                    throw new IllegalArgumentException("Invalid allocation row template");
                }
                return super.createSqlSource(configuration, sql, parameterType);
            });
            return plan.getBoundSql(parameters);
        };
    }

    private static String expand(String row, int size) {
        if (!row.contains("#{r.")) {
            throw new IllegalArgumentException("Missing allocation binding");
        }
        var values = new StringJoiner(",");
        for (int i = 0; i < size; i++) {
            values.add(row.replace("#{r.", "#{rows[" + i + "]."));
        }
        return values.toString();
    }
}
