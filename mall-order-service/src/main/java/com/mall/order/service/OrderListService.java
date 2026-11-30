package com.mall.order.service;

import com.mall.common.ResultCode;
import com.mall.common.exception.BizException;
import com.mall.order.domain.dto.OrderListItem;
import com.mall.order.domain.dto.OrderListPage;
import com.mall.order.domain.entity.SeckillOrder;
import com.mall.order.mapper.SeckillOrderMapper;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;

import java.nio.charset.StandardCharsets;
import java.time.LocalDateTime;
import java.time.format.DateTimeParseException;
import java.util.Base64;
import java.util.List;

@Service
@RequiredArgsConstructor
public class OrderListService {

    private static final int MAX_LIMIT = 50;
    private static final int MAX_CURSOR_LENGTH = 512;
    private final SeckillOrderMapper orderMapper;

    public OrderListPage pageForUser(long userId, Integer status, int limit, String cursor) {
        return pageInternal(userId, status, limit, cursor);
    }

    public OrderListPage pageAll(Integer status, int limit, String cursor) {
        return pageInternal(null, status, limit, cursor);
    }

    private OrderListPage pageInternal(Long userId, Integer status, int limit, String cursor) {
        if (limit < 1 || limit > MAX_LIMIT) {
            throw new BizException(ResultCode.PARAM_ERROR, "无效的订单状态或每页数量");
        }
        if (status != null && (status < 0 || status > 2)) {
            throw new BizException(ResultCode.PARAM_ERROR, "无效的订单状态或每页数量");
        }

        OrderCursor boundary = OrderCursor.decode(cursor);
        List<SeckillOrder> orders = orderMapper.findPage(userId, status, boundary.createTime(), boundary.orderId(), limit + 1);
        boolean hasMore = orders.size() > limit;
        List<OrderListItem> records = orders.stream().limit(limit).map(OrderListItem::from).toList();
        String nextCursor = hasMore ? OrderCursor.encode(orders.get(limit - 1)) : null;
        return new OrderListPage(records, nextCursor);
    }

    private record OrderCursor(LocalDateTime createTime, String orderId) {

        private static OrderCursor decode(String encoded) {
            if (encoded == null || encoded.isBlank()) {
                return new OrderCursor(null, null);
            }
            if (encoded.length() > MAX_CURSOR_LENGTH) {
                throw invalidCursor();
            }
            try {
                String decoded = new String(Base64.getUrlDecoder().decode(encoded), StandardCharsets.UTF_8);
                String[] parts = decoded.split("\\n", 2);
                if (parts.length != 2
                        || parts[1].isBlank()
                        || parts[1].length() > 64
                        || parts[1].chars().anyMatch(Character::isWhitespace)) {
                    throw invalidCursor();
                }
                LocalDateTime createTime = LocalDateTime.parse(parts[0]);
                if (createTime.getYear() < 1000 || createTime.getYear() > 9999) {
                    throw invalidCursor();
                }
                return new OrderCursor(createTime, parts[1]);
            } catch (IllegalArgumentException | DateTimeParseException e) {
                throw invalidCursor();
            }
        }

        private static String encode(SeckillOrder order) {
            String value = order.getCreateTime() + "\n" + order.getOrderId();
            return Base64.getUrlEncoder().withoutPadding().encodeToString(value.getBytes(StandardCharsets.UTF_8));
        }

        private static BizException invalidCursor() {
            return new BizException(ResultCode.PARAM_ERROR, "无效的订单分页游标");
        }
    }
}
