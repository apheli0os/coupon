package com.mall.order.mapper;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import org.apache.ibatis.builder.xml.XMLMapperEntityResolver;
import org.apache.ibatis.mapping.BoundSql;
import org.apache.ibatis.mapping.ParameterMapping;
import org.apache.ibatis.mapping.SqlSource;
import org.apache.ibatis.parsing.XPathParser;
import org.apache.ibatis.scripting.xmltags.DynamicContext;
import org.apache.ibatis.scripting.xmltags.XMLLanguageDriver;
import org.apache.ibatis.session.Configuration;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;

public final class CheckoutBatchLanguageDriver extends XMLLanguageDriver {
    private static final int CACHE_LIMIT = 64;
    private static final Set<String> FIELDS = Set.of("userId", "orderId", "capturedAmount", "capturedAt", "couponId", "eventFlags");

    @Override
    public SqlSource createSqlSource(Configuration configuration, String script, Class<?> type) {
        String collection = collection(script);
        SqlSource original = super.createSqlSource(configuration, script, type);
        Cache<Integer, Plan> plans = Caffeine.newBuilder()
                .maximumWeight(512)
                .weigher((Integer count, Plan plan) -> count)
                .build();
        return parameters -> {
            if (!(parameters instanceof Map<?, ?> args) || !(args.get(collection) instanceof List<?> rows) || rows.isEmpty()) {
                throw new IllegalArgumentException("Expected a nonempty checkout batch");
            }
            if (rows.size() > CACHE_LIMIT) {
                return original.getBoundSql(parameters);
            }
            Plan plan = plans.get(rows.size(), size -> compile(original, collection, size));
            return plan.bind(configuration, parameters, rows);
        };
    }

    private static String collection(String script) {
        if (!script.startsWith("<script>") || script.contains("${") || script.contains("<!")) {
            throw new IllegalArgumentException("Expected a static checkout template");
        }
        String name = null;
        var xml = new XPathParser(script, false, null, new XMLMapperEntityResolver());
        for (var node : xml.evalNodes("/script//*")) {
            String current = node.getStringAttribute("collection");
            if (!"foreach".equals(node.getName()) || current == null || !Set.of("rows", "orders").contains(current)
                    || node.getStringAttribute("index") != null || !node.getChildren().isEmpty()
                    || name != null && !name.equals(current)) {
                throw new IllegalArgumentException("All checkout loops must iterate the same row list");
            }
            name = current;
        }
        if (name == null) {
            throw new IllegalArgumentException("Missing checkout row loop");
        }
        return name;
    }

    private static Plan compile(SqlSource source, String collection, int size) {
        var slots = new ArrayList<Slot>(size);
        for (int i = 0; i < size; i++) {
            slots.add(new Slot(i, 0L, "", BigDecimal.ZERO, LocalDateTime.MIN, 0L, 0));
        }
        BoundSql template = source.getBoundSql(Map.of(collection, slots));
        var bindings = new ArrayList<Binding>();
        template.getAdditionalParameters().forEach((name, value) -> {
            if (value instanceof Slot slot) {
                bindings.add(new Binding(name, slot.index()));
            }
        });
        for (var mapping : template.getParameterMappings()) {
            String name = mapping.getProperty();
            int dot = name.indexOf('.');
            if (!"flag".equals(name) && (dot < 1 || !FIELDS.contains(name.substring(dot + 1))
                    || !(template.getAdditionalParameter(name.substring(0, dot)) instanceof Slot))) {
                throw new IllegalArgumentException("Unknown checkout binding " + name);
            }
        }
        if (bindings.size() < size) {
            throw new IllegalArgumentException("Incomplete checkout bindings");
        }
        return new Plan(template.getSql(), List.copyOf(template.getParameterMappings()), List.copyOf(bindings));
    }

    private record Slot(int index, long userId, String orderId, BigDecimal capturedAmount,
                        LocalDateTime capturedAt, Long couponId, Integer eventFlags) { }

    private record Binding(String name, int index) { }

    private record Plan(String sql, List<ParameterMapping> mappings, List<Binding> bindings) {
        BoundSql bind(Configuration config, Object args, List<?> rows) {
            var bound = new BoundSql(config, sql, mappings, args);
            bound.getAdditionalParameters().put(DynamicContext.PARAMETER_OBJECT_KEY, args);
            bound.getAdditionalParameters().put(DynamicContext.DATABASE_ID_KEY, config.getDatabaseId());
            for (var binding : bindings) {
                bound.getAdditionalParameters().put(binding.name(), rows.get(binding.index()));
            }
            return bound;
        }
    }
}
