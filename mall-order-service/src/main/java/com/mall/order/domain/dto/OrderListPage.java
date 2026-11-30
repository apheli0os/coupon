package com.mall.order.domain.dto;

import java.util.List;

public record OrderListPage(List<OrderListItem> records, String nextCursor) {
}
