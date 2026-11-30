package com.mall.order.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.mall.order.domain.entity.SeckillOrder;
import com.mall.order.mapper.SeckillOrderMapper;
import org.junit.jupiter.api.Test;
import org.mybatis.spring.SqlSessionTemplate;

import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class OrderSnapshotWriterTest {

    @Test
    void emitsOneJsonRecordPerLineAndDiscardsEachKeysetPage() throws Exception {
        var mapper = mock(SeckillOrderMapper.class);
        var session = mock(SqlSessionTemplate.class);
        var json = new ObjectMapper().findAndRegisterModules();
        var writer = new OrderSnapshotWriter(mapper, session, json);
        LocalDateTime from = LocalDateTime.of(2026, 11, 1, 0, 0);
        LocalDateTime until = from.plusDays(1);
        var page = new ArrayList<SeckillOrder>();
        for (int i = OrderSnapshotWriter.PAGE_SIZE; i >= 0; i--) {
            var order = new SeckillOrder();
            order.setOrderId("order-" + i);
            order.setUserId(9007199254740993L);
            order.setCreateTime(from);
            order.setProductName("商品\n第二行");
            order.setStatus(1);
            page.add(order);
        }
        int limit = OrderSnapshotWriter.PAGE_SIZE;
        when(mapper.findPageWithinDates(null, 1, null, null, limit, from, until)).thenReturn(page.subList(0, limit));
        when(mapper.findPageWithinDates(null, 1, from, "order-1", limit, from, until)).thenReturn(List.of(page.get(limit)));
        ByteArrayOutputStream result = new ByteArrayOutputStream();
        writer.write(1, from, until, result);
        var lines = result.toString(StandardCharsets.UTF_8).lines().toList();
        assertEquals(limit + 1, lines.size());
        var last = json.readTree(lines.get(limit));
        assertEquals("order-0", last.get("orderId").asText());
        assertEquals("9007199254740993", last.get("userId").textValue());
        assertEquals("商品\n第二行", last.get("productName").textValue());
        verify(session, times(2)).clearCache();
    }
}
