package com.mall.order.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.mall.order.domain.dto.OrderListItem;
import com.mall.order.domain.entity.SeckillOrder;
import com.mall.order.mapper.SeckillOrderMapper;
import lombok.RequiredArgsConstructor;
import org.mybatis.spring.SqlSessionTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;

import java.io.IOException;
import java.io.OutputStream;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.List;

@Service
@RequiredArgsConstructor
public class OrderSnapshotWriter {

    static final int PAGE_SIZE = 256;
    static final long MAX_BYTES = 128L * 1024 * 1024;

    private final SeckillOrderMapper orders;
    private final SqlSessionTemplate session;
    private final ObjectMapper json;

    @Transactional(readOnly = true, isolation = Isolation.REPEATABLE_READ, timeout = 120, rollbackFor = IOException.class)
    public void write(Integer status, LocalDateTime fromTime, LocalDateTime untilTime, OutputStream output) throws IOException {
        long start = System.nanoTime();
        long bytes = 0;
        LocalDateTime beforeTime = null;
        String beforeId = null;
        while (true) {
            if (Thread.currentThread().isInterrupted() || System.nanoTime() - start >= Duration.ofMinutes(2).toNanos()) {
                throw new IOException("Order snapshot timed out");
            }
            List<SeckillOrder> page = orders.findPageWithinDates(null, status, beforeTime, beforeId, PAGE_SIZE, fromTime, untilTime);
            session.clearCache();
            for (SeckillOrder order : page) {
                byte[] line = json.writeValueAsBytes(OrderListItem.from(order));
                bytes += line.length + 1;
                if (bytes > MAX_BYTES) {
                    throw new IOException("Order snapshot exceeds file size limit");
                }
                output.write(line);
                output.write('\n');
            }
            if (page.size() < PAGE_SIZE) {
                return;
            }
            SeckillOrder last = page.get(page.size() - 1);
            beforeTime = last.getCreateTime();
            beforeId = last.getOrderId();
        }
    }
}
