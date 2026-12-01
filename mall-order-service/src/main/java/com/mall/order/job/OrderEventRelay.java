package com.mall.order.job;

import com.mall.common.constants.CommonConstant;
import com.mall.common.message.OrderPaidMessage;
import com.mall.common.message.SeckillOrderMessage;
import com.mall.order.domain.entity.SeckillOrder;
import com.mall.order.mapper.SeckillOrderMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

@Slf4j
@Component
@RequiredArgsConstructor
public class OrderEventRelay {

    private final SeckillOrderMapper orders;
    private final KafkaTemplate<String, Object> kafka;
    private static final int PAGE_SIZE = 256;
    private static final int MAX_IDLE_SKIPS = 3;
    private int idleSkips;
    private int ticksUntilScan;
    private final Map<Integer, Cursor> cursors = new HashMap<>();

    private record Cursor(String after, String through) { }

    private enum Event {
        CREATED(1, CommonConstant.MQ_TOPIC_SECKILL_ORDER_CREATED),
        PAID(2, CommonConstant.MQ_TOPIC_ORDER_PAID),
        CANCELLED(4, CommonConstant.MQ_TOPIC_SECKILL_CANCEL);

        final int flag;
        final String topic;

        Event(int flag, String topic) {
            this.flag = flag;
            this.topic = topic;
        }
    }

    @Scheduled(fixedDelayString = "${mall.order.outbox-poll-ms:50}")
    public synchronized void publishPending() {
        if (ticksUntilScan > 0) {
            ticksUntilScan--;
            return;
        }
        boolean foundEvents = false;
        for (int flags : List.of(1, 2, 3, 4, 5)) {
            var rows = nextPage(flags);
            foundEvents |= !rows.isEmpty();
            for (Event event : Event.values()) {
                if ((flags & event.flag) != 0) {
                    publish(rows, event);
                }
            }
        }
        idleSkips = foundEvents ? 0 : Math.min(MAX_IDLE_SKIPS, 2 * idleSkips + 1);
        ticksUntilScan = idleSkips;
    }

    private List<SeckillOrder> nextPage(int flags) {
        Cursor cursor = cursors.get(flags);
        String through = cursor == null ? null : cursor.through();
        var rows = orders.pendingEvents(flags, cursor == null ? null : cursor.after(), through, PAGE_SIZE);
        if (rows.size() == PAGE_SIZE) {
            String after = rows.get(rows.size() - 1).getOrderId();
            if (through == null) {
                through = orders.lastPendingOrder(flags);
            }
            if (through != null && !after.equals(through)) {
                cursors.put(flags, new Cursor(after, through));
                return rows;
            }
        }
        cursors.remove(flags);
        return rows;
    }

    private void publish(List<SeckillOrder> rows, Event event) {
        List<CompletableFuture<SeckillOrder>> sends = new ArrayList<>();
        for (SeckillOrder row : rows) {
            if ((row.getEventFlags() & event.flag) == 0) {
                continue;
            }
            try {
                sends.add(kafka.send(topic(row, event), row.getOrderId(), payload(row, event))
                    .orTimeout(5, TimeUnit.SECONDS).handle((result, error) -> {
                        if (error != null) {
                            log.warn("Order event {} awaiting retry for {}", event, row.getOrderId(), error);
                            return null;
                        }
                        return row;
                    }));
            } catch (RuntimeException error) {
                log.warn("Order event {} awaiting retry for {}", event, row.getOrderId(), error);
            }
        }
        var acknowledged = sends.stream().map(CompletableFuture::join).filter(java.util.Objects::nonNull).toList();
        if (!acknowledged.isEmpty()) {
            orders.acknowledgeEvents(event.flag, acknowledged);
        }
    }

    private Object payload(SeckillOrder row, Event event) {
        if (event == Event.PAID) {
            var paid = new OrderPaidMessage();
            paid.setOrderId(row.getOrderId());
            paid.setUserId(row.getUserId());
            paid.setCouponId(row.getCouponId());
            paid.setPayTime(row.getPayTime());
            return paid;
        }
        var sale = new SeckillOrderMessage();
        sale.setOrderId(row.getOrderId());
        sale.setUserId(row.getUserId());
        sale.setActivityId(row.getActivityId());
        sale.setQuantity(row.getQuantity());
        sale.setStockBucket(row.getStockBucket());
        sale.setCreateTime(row.getCreateTime());
        return sale;
    }

    private String topic(SeckillOrder row, Event event) {
        if (row.getStockBucket() == null || row.getStockBucket() >= 0) {
            return event.topic;
        }
        return switch (event) {
            case CREATED -> CommonConstant.MQ_TOPIC_DURABLE_CREATED;
            case CANCELLED -> CommonConstant.MQ_TOPIC_DURABLE_CANCEL;
            case PAID -> event.topic;
        };
    }
}
