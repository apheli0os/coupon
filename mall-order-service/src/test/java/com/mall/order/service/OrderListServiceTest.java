package com.mall.order.service;

import com.mall.common.ResultCode;
import com.mall.common.exception.BizException;
import com.mall.order.domain.dto.OrderListItem;
import com.mall.order.domain.dto.OrderListPage;
import com.mall.order.domain.entity.SeckillOrder;
import com.mall.order.mapper.SeckillOrderMapper;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class OrderListServiceTest {

    private static final LocalDateTime CREATED = LocalDateTime.of(2026, 1, 2, 3, 4, 5);
    private final SeckillOrderMapper mapper = mock(SeckillOrderMapper.class);
    private final OrderListService service = new OrderListService(mapper);

    @Test
    void nextPageStartsAfterLastReturnedOrderWithinSameSecond() {
        when(mapper.findPage(1001L, 0, null, null, 3)).thenReturn(List.of(order("103"), order("102"), order("101")));
        when(mapper.findPage(1001L, 0, CREATED, "102", 3)).thenReturn(List.of(order("101")));

        OrderListPage first = service.pageForUser(1001L, 0, 2, null);
        assertEquals(List.of("103", "102"), ids(first));
        assertEquals(new BigDecimal("25.00"), first.records().get(0).payAmount());
        assertNotNull(first.nextCursor());

        OrderListPage second = service.pageForUser(1001L, 0, 2, first.nextCursor());
        assertEquals(List.of("101"), ids(second));
        assertNull(second.nextCursor());
    }

    @Test
    void blankCursorStartsFromFirstPage() {
        when(mapper.findPage(1001L, null, null, null, 21)).thenReturn(List.of(order("103")));

        assertEquals(List.of("103"), ids(service.pageForUser(1001L, null, 20, "")));
        assertEquals(List.of("103"), ids(service.pageForUser(1001L, null, 20, "   ")));
    }

    @Test
    void invalidCursorOrQueryNeverReachesDatabase() {
        assertEquals(ResultCode.PARAM_ERROR.getCode(), assertThrows(
                BizException.class, () -> service.pageAll(null, 20, "invalid")).getCode());
        String spaceOrderCursor = java.util.Base64.getUrlEncoder().withoutPadding()
                .encodeToString("2026-01-02T03:04:05\n102 103".getBytes(java.nio.charset.StandardCharsets.UTF_8));
        assertEquals(ResultCode.PARAM_ERROR.getCode(), assertThrows(
                BizException.class, () -> service.pageAll(null, 20, spaceOrderCursor)).getCode());
        assertThrows(BizException.class, () -> service.pageForUser(1001L, 4, 20, null));
        assertThrows(BizException.class, () -> service.pageForUser(1001L, null, 51, null));
        verifyNoInteractions(mapper);
    }

    @Test
    void canFilterPendingMerchantPostings() {
        when(mapper.findPage(1001L, 3, null, null, 21)).thenReturn(List.of());
        assertEquals(List.of(), ids(service.pageForUser(1001L, 3, 20, null)));
        verify(mapper).findPage(1001L, 3, null, null, 21);
    }

    private static List<String> ids(OrderListPage page) {
        return page.records().stream().map(OrderListItem::orderId).toList();
    }

    private static SeckillOrder order(String id) {
        SeckillOrder order = new SeckillOrder();
        order.setOrderId(id);
        order.setUserId(1001L);
        order.setStatus(0);
        order.setCreateTime(CREATED);
        order.setTotalAmount(new BigDecimal("25.00"));
        return order;
    }
}
