package com.mall.order.controller;

import com.mall.common.ResultCode;
import com.mall.common.context.UserContext;
import com.mall.common.exception.BizException;
import com.mall.order.service.OrderListService;
import com.mall.order.service.OrderService;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;

class OrderControllerListTest {

    private final OrderListService queries = mock(OrderListService.class);
    private final OrderController controller = new OrderController(mock(OrderService.class), queries);

    @AfterEach
    void clearContext() {
        UserContext.clear();
    }

    @Test
    void ordinaryUserCanOnlyRequestOwnPage() {
        UserContext.set(1001L, "USER");
        assertEquals(ResultCode.FORBIDDEN.getCode(), assertThrows(
                BizException.class, () -> controller.listAllOrders(null, 20, null)).getCode());
        verifyNoInteractions(queries);

        controller.listMyOrders(0, 20, "cursor");
        verify(queries).pageForUser(1001L, 0, 20, "cursor");
    }

    @Test
    void authenticatedAdminCanRequestGlobalPage() {
        UserContext.set(1001L, "ADMIN");
        controller.listAllOrders(null, 20, null);
        verify(queries).pageAll(null, 20, null);
    }

    @Test
    void unauthenticatedCallerCannotAccessOrderLists() {
        UserContext.clear();
        assertEquals(ResultCode.UNAUTHORIZED.getCode(), assertThrows(
                BizException.class, () -> controller.listAllOrders(null, 20, null)).getCode());
        assertEquals(ResultCode.UNAUTHORIZED.getCode(), assertThrows(
                BizException.class, () -> controller.listMyOrders(null, 20, null)).getCode());
        verifyNoInteractions(queries);
    }
}
