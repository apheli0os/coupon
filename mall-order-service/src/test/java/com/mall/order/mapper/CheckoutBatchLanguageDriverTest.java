package com.mall.order.mapper;

import com.baomidou.mybatisplus.core.MybatisConfiguration;
import com.mall.order.domain.dto.LocalPayment.Delivery;
import com.mall.order.domain.entity.SeckillOrder;
import com.mall.order.mapper.LocalPaymentMapper.PostingRow;
import org.apache.ibatis.annotations.Insert;
import org.apache.ibatis.annotations.Lang;
import org.apache.ibatis.annotations.Select;
import org.apache.ibatis.annotations.Update;
import org.apache.ibatis.mapping.BoundSql;
import org.apache.ibatis.mapping.MappedStatement;
import org.apache.ibatis.scripting.defaults.DefaultParameterHandler;
import org.apache.ibatis.scripting.xmltags.XMLLanguageDriver;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.math.BigDecimal;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

class CheckoutBatchLanguageDriverTest {
    private final MybatisConfiguration config = new MybatisConfiguration();

    CheckoutBatchLanguageDriverTest() {
        config.addMapper(SeckillOrderMapper.class);
        config.addMapper(LocalPaymentMapper.class);
    }

    @Test
    void allCheckoutPlansMatchNativeSqlAndEveryJdbcBindingIncludingFlagsAndFallbackSizes() throws Exception {
        int compared = 0;
        for (var owner : List.of(SeckillOrderMapper.class, LocalPaymentMapper.class)) {
            for (Method method : owner.getDeclaredMethods()) {
                var language = method.getAnnotation(Lang.class);
                if (language == null || language.value() != CheckoutBatchLanguageDriver.class) {
                    continue;
                }
                compared++;
                var mapped = config.getMappedStatement(owner.getName() + "." + method.getName());
                var nativeSource = new XMLLanguageDriver().createSqlSource(config, script(method), Map.class);
                for (int count : List.of(1, 2, 8, 16, 17, 32, 64, 65)) {
                    BoundSql first = null;
                    for (int flag : List.of(1, 4)) {
                        var args = params(method.getName(), count, flag);
                        var expected = nativeSource.getBoundSql(args);
                        var actual = mapped.getBoundSql(args);
                        assertEquals(expected.getSql(), actual.getSql(), method.getName());
                        assertFalse(actual.getSql().contains("order'"));
                        assertSame(args, actual.getParameterObject());
                        assertEquals(expected.getAdditionalParameters(), actual.getAdditionalParameters());
                        assertEquals(values(mapped, args, expected), values(mapped, args, actual), method.getName());
                        if (first != null) {
                            assertNotSame(first.getAdditionalParameters(), actual.getAdditionalParameters());
                            if (count <= 64) {
                                assertSame(first.getParameterMappings(), actual.getParameterMappings());
                            } else {
                                assertNotSame(first.getParameterMappings(), actual.getParameterMappings());
                            }
                        }
                        first = actual;
                    }
                }
            }
        }
        assertEquals(15, compared);
    }

    @Test
    void parallelReuseKeepsOrderKeyCaseOwnerAndTimestampWithTheCallingBatch() throws Exception {
        var mapped = config.getMappedStatement(SeckillOrderMapper.class.getName() + ".postCapturedTogether");
        var method = SeckillOrderMapper.class.getMethod("postCapturedTogether", List.class);
        var source = new XMLLanguageDriver().createSqlSource(config, script(method), Map.class);
        var executor = Executors.newFixedThreadPool(3);
        try {
            var tasks = new ArrayList<Callable<Boolean>>();
            for (int i = 0; i < 40; i++) {
                var args = params(method.getName(), 4, i + 1);
                var expected = values(mapped, args, source.getBoundSql(args));
                tasks.add(() -> expected.equals(values(mapped, args, mapped.getBoundSql(args))));
            }
            for (var future : executor.invokeAll(tasks, 10, TimeUnit.SECONDS)) {
                assertEquals(Boolean.TRUE, future.get());
            }
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void refusesEmptyOrDataDependentTemplates() {
        var mapped = config.getMappedStatement(SeckillOrderMapper.class.getName() + ".lockPaymentBatch");
        assertThrows(IllegalArgumentException.class, () -> mapped.getBoundSql(Map.of("orders", List.of())));
        assertThrows(IllegalArgumentException.class, () -> mapped.getBoundSql(Map.of()));
        var driver = new CheckoutBatchLanguageDriver();
        for (String body : List.of("<if test='flag == 1'>x</if>",
                "<foreach collection='orders' item='o'>${o.userId}</foreach>",
                "<foreach collection='orders' item='o'><if test='o != null'>#{o.userId}</if></foreach>",
                "<foreach collection='orders' item='o'>#{o.userId}</foreach><foreach collection='rows' item='r'>#{r.userId}</foreach>")) {
            assertThrows(IllegalArgumentException.class, () ->
                    driver.createSqlSource(config, "<script>" + body + "</script>", Map.class));
        }
    }

    private static String script(Method method) {
        if (method.isAnnotationPresent(Select.class)) {
            return String.join(" ", method.getAnnotation(Select.class).value()).trim();
        }
        if (method.isAnnotationPresent(Update.class)) {
            return String.join(" ", method.getAnnotation(Update.class).value()).trim();
        }
        return String.join(" ", method.getAnnotation(Insert.class).value()).trim();
    }

    private static Map<String, ?> params(String method, int count, int flag) {
        var rows = new ArrayList<Object>(count);
        for (int i = 0; i < count; i++) {
            long buyer = flag * 1000L + i;
            String id = "order'" + (i % 2 == 0 ? "X" : "x") + (i / 2) + "-" + flag;
            if (method.equals("acknowledgeEventMasks") || method.equals("lockPendingEventOwners")) {
                rows.add(new SeckillOrderMapper.EventAck(id, buyer, 1 + (i + flag) % 5));
            } else if (method.equals("lockAcknowledgeableEvents") || method.equals("acknowledgeEvents")) {
                var order = new SeckillOrder();
                order.setUserId(buyer);
                order.setOrderId(id);
                rows.add(order);
            } else if (method.equals("markConfirmedBatch") || method.equals("captureMarkedBatch")) {
                rows.add(new LocalPaymentMapper.ConfirmedRow(buyer, id, BigDecimal.valueOf(buyer, 2),
                        (i + flag) % 2 == 0 ? buyer : null));
            } else if (method.equals("enterPosted") || method.equals("postCapturedTogether")) {
                rows.add(new PostingRow(buyer, id, BigDecimal.valueOf(buyer, 2), LocalDateTime.of(2026, 1, 1, 0, 0).plusSeconds(buyer)));
            } else {
                rows.add(new Delivery(buyer, id));
            }
        }
        return Map.of("rows", rows, "orders", rows, "flag", flag);
    }

    private static List<Object> values(MappedStatement mapped, Map<String, ?> params, BoundSql sql) throws SQLException {
        var calls = new ArrayList<>();
        var statement = (PreparedStatement) Proxy.newProxyInstance(CheckoutBatchLanguageDriverTest.class.getClassLoader(),
                new Class<?>[]{PreparedStatement.class}, (proxy, method, args) -> {
                    if (!method.getName().startsWith("set") || args == null || args.length != 2) {
                        throw new AssertionError(method.getName());
                    }
                    calls.add(List.of(method.getName(), args[0], args[1]));
                    return null;
                });
        new DefaultParameterHandler(mapped, params, sql).setParameters(statement);
        return calls;
    }
}
