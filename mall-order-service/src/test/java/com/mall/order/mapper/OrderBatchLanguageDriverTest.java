package com.mall.order.mapper;

import com.baomidou.mybatisplus.core.MybatisConfiguration;
import com.mall.order.domain.entity.SeckillOrder;
import org.apache.ibatis.mapping.MappedStatement;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class OrderBatchLanguageDriverTest {
    @Test
    void cachesOnlyParameterMappingsAndUsesCurrentValuesForEveryCall() {
        var configuration = new MybatisConfiguration();
        configuration.addMapper(SeckillOrderMapper.class);
        var strict = statement(configuration, "insertBatchStrict");
        var ignore = statement(configuration, "insertBatchIgnore");
        var first = new SeckillOrder();
        first.setOrderId("quoted'order");
        var second = new SeckillOrder();
        second.setOrderId("next");
        var original = strict.getBoundSql(Map.of("orders", List.of(first, second)));
        var reversed = strict.getBoundSql(Map.of("orders", List.of(second, first)));
        assertTrue(original.getSql().startsWith("INSERT INTO seckill_order"));
        assertFalse(original.getSql().contains(first.getOrderId()));
        assertTrue(ignore.getBoundSql(Map.of("orders", List.of(first))).getSql().startsWith("INSERT IGNORE INTO seckill_order"));
        assertEquals(16, strict.getBoundSql(Map.of("orders", List.of(first))).getParameterMappings().size());
        assertEquals(32, reversed.getParameterMappings().size());
        assertEquals("orders[0].orderId", original.getParameterMappings().get(0).getProperty());
        assertEquals("orders[1].userId", original.getParameterMappings().get(17).getProperty());
        assertSame(original.getParameterMappings(), reversed.getParameterMappings());
        assertEquals("next", configuration.newMetaObject(reversed.getParameterObject()).getValue("orders[0].orderId"));
        assertThrows(IllegalArgumentException.class, () -> strict.getBoundSql(Map.of("orders", List.of())));
    }

    private MappedStatement statement(MybatisConfiguration configuration, String method) {
        return configuration.getMappedStatement(SeckillOrderMapper.class.getName() + "." + method);
    }
}
