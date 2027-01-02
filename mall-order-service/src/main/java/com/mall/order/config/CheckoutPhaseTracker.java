package com.mall.order.config;

import com.mall.common.R;
import com.mall.order.domain.dto.LocalPayment.Delivery;
import io.micrometer.core.instrument.Clock;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;

import java.util.concurrent.TimeUnit;

public final class CheckoutPhaseTracker {

    public static final String METER = "mall.checkout.phase";

    public static final String PAY_DISPATCH = "pay_dispatch";
    public static final String PAY_ENTRY = "pay_entry";
    public static final String PAY_CAPTURE = "pay_capture";
    public static final String PAY_PUBLISH = "pay_publish";
    public static final String PAY_UNLOCK = "pay_unlock";
    public static final String PAY_WRITE = "pay_write";
    public static final String PAY_TOTAL = "pay_total";

    public static final String BIND_DISPATCH = "bind_dispatch";
    public static final String BIND_ENTRY = "bind_entry";
    public static final String BIND_PRECHECK = "bind_precheck";
    public static final String BIND_LOCK_RPC = "bind_lock_rpc";
    public static final String BIND_COMMIT = "bind_commit";
    public static final String BIND_UNLOCK = "bind_unlock";
    public static final String BIND_WRITE = "bind_write";
    public static final String BIND_TOTAL = "bind_total";

    enum Kind {
        PAY, BIND
    }

    static final class Span {
        final Kind kind;
        final long start;
        String orderId;
        long userId;
        boolean controllerEntered;
        long controllerStart;
        boolean serviceEntered;
        long serviceStart;
        boolean publishMarked;
        long publishMark;
        boolean rpcEntered;
        long rpcStart;
        boolean rpcExited;
        long rpcEnd;
        boolean serviceExited;
        long serviceEnd;
        long controllerEnd;
        boolean succeeded;

        Span(Kind kind, long start) {
            this.kind = kind;
            this.start = start;
        }
    }

    private final Clock clock;
    private final ThreadLocal<Span> current = new ThreadLocal<>();

    private final Timer payDispatch;
    private final Timer payEntry;
    private final Timer payCapture;
    private final Timer payPublish;
    private final Timer payUnlock;
    private final Timer payWrite;
    private final Timer payTotal;

    private final Timer bindDispatch;
    private final Timer bindEntry;
    private final Timer bindPrecheck;
    private final Timer bindLockRpc;
    private final Timer bindCommit;
    private final Timer bindUnlock;
    private final Timer bindWrite;
    private final Timer bindTotal;

    public CheckoutPhaseTracker(MeterRegistry registry) {
        this.clock = registry.config().clock();
        this.payDispatch = timer(registry, PAY_DISPATCH);
        this.payEntry = timer(registry, PAY_ENTRY);
        this.payCapture = timer(registry, PAY_CAPTURE);
        this.payPublish = timer(registry, PAY_PUBLISH);
        this.payUnlock = timer(registry, PAY_UNLOCK);
        this.payWrite = timer(registry, PAY_WRITE);
        this.payTotal = timer(registry, PAY_TOTAL);
        this.bindDispatch = timer(registry, BIND_DISPATCH);
        this.bindEntry = timer(registry, BIND_ENTRY);
        this.bindPrecheck = timer(registry, BIND_PRECHECK);
        this.bindLockRpc = timer(registry, BIND_LOCK_RPC);
        this.bindCommit = timer(registry, BIND_COMMIT);
        this.bindUnlock = timer(registry, BIND_UNLOCK);
        this.bindWrite = timer(registry, BIND_WRITE);
        this.bindTotal = timer(registry, BIND_TOTAL);
    }

    private static Timer timer(MeterRegistry registry, String phase) {
        return registry.timer(METER, "phase", phase);
    }

    Span active() {
        return current.get();
    }

    Span begin(Kind kind) {
        Span previous = current.get();
        current.set(new Span(kind, clock.monotonicTime()));
        return previous;
    }

    void end(Span previous, boolean completed, int status) {
        Span span = current.get();
        restore(previous);
        if (span == null || !completed || status < 200 || status >= 300 || !span.succeeded) {
            return;
        }
        long end = clock.monotonicTime();
        if (span.kind == Kind.PAY) {
            if (span.publishMarked) {
                recordPay(span, end);
            }
        } else if (span.rpcEntered && span.rpcExited) {
            recordBind(span, end);
        }
    }

    void onControllerStart(Kind kind) {
        Span span = active(kind);
        if (span != null && !span.controllerEntered) {
            span.controllerEntered = true;
            span.controllerStart = clock.monotonicTime();
        }
    }

    void onControllerEnd(Kind kind, Object result) {
        Span span = active(kind);
        if (span != null && span.controllerEntered) {
            span.controllerEnd = clock.monotonicTime();
            span.succeeded = span.serviceExited && isSuccessResponse(result);
        }
    }

    void onPayServiceStart(String orderId, long userId) {
        Span span = active(Kind.PAY);
        if (span != null && !span.serviceEntered) {
            span.orderId = orderId;
            span.userId = userId;
            span.serviceEntered = true;
            span.serviceStart = clock.monotonicTime();
        }
    }

    void onServiceStart(Kind kind) {
        Span span = active(kind);
        if (span != null && !span.serviceEntered) {
            span.serviceEntered = true;
            span.serviceStart = clock.monotonicTime();
        }
    }

    void onServiceEnd(Kind kind) {
        Span span = active(kind);
        if (span != null && span.serviceEntered) {
            span.serviceEnd = clock.monotonicTime();
            span.serviceExited = true;
        }
    }

    void onPayPublishMark(Delivery delivery) {
        Span span = active(Kind.PAY);
        if (span != null && span.serviceEntered && !span.serviceExited && !span.publishMarked
                && delivery != null && delivery.userId() == span.userId
                && span.orderId != null && span.orderId.equals(delivery.orderId())) {
            span.publishMarked = true;
            span.publishMark = clock.monotonicTime();
        }
    }

    void onBindRpcStart() {
        Span span = active(Kind.BIND);
        if (span != null && span.serviceEntered && !span.rpcEntered) {
            span.rpcEntered = true;
            span.rpcStart = clock.monotonicTime();
        }
    }

    void onBindRpcEnd() {
        Span span = active(Kind.BIND);
        if (span != null && span.rpcEntered && !span.rpcExited) {
            span.rpcEnd = clock.monotonicTime();
            span.rpcExited = true;
        }
    }

    private Span active(Kind kind) {
        Span span = current.get();
        return span != null && span.kind == kind ? span : null;
    }

    private void restore(Span previous) {
        if (previous == null) {
            current.remove();
        } else {
            current.set(previous);
        }
    }

    private static boolean isSuccessResponse(Object result) {
        return result instanceof R<?> response && response.isSuccess() && response.getData() != null;
    }

    private void recordPay(Span span, long end) {
        long p0 = span.start;
        long p1 = Math.max(span.controllerStart, p0);
        long p2 = Math.max(span.serviceStart, p1);
        long p4 = Math.max(span.serviceEnd, p2);
        long p3 = Math.min(p4, Math.max(span.publishMark, p2));
        long p5 = Math.max(span.controllerEnd, p4);
        long p6 = Math.max(end, p5);
        try {
            payDispatch.record(p1 - p0, TimeUnit.NANOSECONDS);
            payEntry.record(p2 - p1, TimeUnit.NANOSECONDS);
            payCapture.record(p3 - p2, TimeUnit.NANOSECONDS);
            payPublish.record(p4 - p3, TimeUnit.NANOSECONDS);
            payUnlock.record(p5 - p4, TimeUnit.NANOSECONDS);
            payWrite.record(p6 - p5, TimeUnit.NANOSECONDS);
            payTotal.record(p6 - p0, TimeUnit.NANOSECONDS);
        } catch (RuntimeException ignored) {
        }
    }

    private void recordBind(Span span, long end) {
        long b0 = span.start;
        long b1 = Math.max(span.controllerStart, b0);
        long b2 = Math.max(span.serviceStart, b1);
        long b5 = Math.max(span.serviceEnd, b2);
        long b3 = Math.min(b5, Math.max(span.rpcStart, b2));
        long b4 = Math.min(b5, Math.max(span.rpcEnd, b3));
        long b6 = Math.max(span.controllerEnd, b5);
        long b7 = Math.max(end, b6);
        try {
            bindDispatch.record(b1 - b0, TimeUnit.NANOSECONDS);
            bindEntry.record(b2 - b1, TimeUnit.NANOSECONDS);
            bindPrecheck.record(b3 - b2, TimeUnit.NANOSECONDS);
            bindLockRpc.record(b4 - b3, TimeUnit.NANOSECONDS);
            bindCommit.record(b5 - b4, TimeUnit.NANOSECONDS);
            bindUnlock.record(b6 - b5, TimeUnit.NANOSECONDS);
            bindWrite.record(b7 - b6, TimeUnit.NANOSECONDS);
            bindTotal.record(b7 - b0, TimeUnit.NANOSECONDS);
        } catch (RuntimeException ignored) {
        }
    }
}
