package com.mall.coupon.job;

import com.mall.coupon.mapper.CouponStockOperationMapper;
import com.mall.coupon.mapper.CouponStockOperationMapper.Backlog;
import com.mall.coupon.mapper.CouponStockOperationMapper.Work;
import com.mall.coupon.service.CouponStockOperations;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class CouponStockRecoveryJobTest {
    private final CouponStockOperationMapper rows = mock();
    private final CouponStockOperations stock = mock();
    private final SimpleMeterRegistry metrics = new SimpleMeterRegistry();

    @AfterEach
    void closeRegistry() {
        metrics.close();
    }

    @Test
    void onlyTheLeaseWinnerRetriesAndAFailedTemplateDoesNotBlockOtherTemplates() {
        var job = new CouponStockRecoveryJob(rows, stock, metrics);
        var bad = new Work("bad", 1);
        var otherWorker = new Work("leased", 2);
        var next = new Work("fresh", 3);
        when(rows.due(32)).thenReturn(List.of(bad, otherWorker, next));
        when(rows.lease("bad")).thenReturn(1);
        when(rows.lease("fresh")).thenReturn(1);
        when(rows.backlog()).thenReturn(new Backlog(2, 1_234_500));
        doThrow(new IllegalStateException("unavailable template")).when(stock).recover(bad);
        job.recover();
        var sequence = inOrder(rows, stock);
        sequence.verify(rows).lease("bad");
        sequence.verify(stock).recover(bad);
        sequence.verify(rows).lease("leased");
        sequence.verify(rows).lease("fresh");
        sequence.verify(stock).recover(next);
        verify(stock, never()).recover(otherWorker);
        assertEquals(2, metrics.get("mall.coupon.stock.increase.pending").gauge().value());
        assertEquals(1234.5, metrics.get("mall.coupon.stock.increase.oldest.pending.ms").gauge().value());
        assertEquals(1, metrics.get("mall.coupon.stock.increase.attempts").tag("outcome", "error").counter().count());
    }

    @Test
    void aFailedScanDoesNotReportAnEmptyBacklog() {
        var job = new CouponStockRecoveryJob(rows, stock, metrics);
        when(rows.due(32)).thenThrow(new IllegalStateException("storage unavailable")).thenReturn(List.of());
        when(rows.backlog()).thenReturn(new Backlog(0, 0));
        job.recover();
        assertEquals(-1, metrics.get("mall.coupon.stock.increase.pending").gauge().value());
        assertEquals(-1, metrics.get("mall.coupon.stock.increase.oldest.pending.ms").gauge().value());
        job.recover();
        assertEquals(0, metrics.get("mall.coupon.stock.increase.pending").gauge().value());
        assertEquals(0, metrics.get("mall.coupon.stock.increase.oldest.pending.ms").gauge().value());
        verifyNoInteractions(stock);
    }
}
