package com.mall.order.service;

public final class OrderDbContext {

    public enum PaymentPhase {
        CAPTURE("capture"), CAPTURE_BATCH("capture_batch"), APPLY("apply"), REQUEST_REFUND("request_refund"),
        REFUND_CHANNEL("refund_channel"), OTHER("other");

        private final String tag;

        PaymentPhase(String tag) {
            this.tag = tag;
        }

        public String tag() {
            return tag;
        }
    }

    private record Scope(OrderDbCategory category, PaymentPhase phase) { }

    private final ThreadLocal<Scope> current = new ThreadLocal<>();

    public OrderDbCategory current() {
        Scope scope = current.get();
        return scope == null ? OrderDbCategory.OTHER : scope.category();
    }

    public PaymentPhase paymentPhase() {
        Scope scope = current.get();
        return scope == null ? PaymentPhase.OTHER : scope.phase();
    }

    public <T> T call(OrderDbCategory category, ThrowingSupplier<T> action) throws Throwable {
        return call(category, PaymentPhase.OTHER, action);
    }

    public <T> T payment(PaymentPhase phase, ThrowingSupplier<T> action) throws Throwable {
        return call(OrderDbCategory.PAY, phase, action);
    }

    private <T> T call(OrderDbCategory category, PaymentPhase phase, ThrowingSupplier<T> action) throws Throwable {
        Scope previous = current.get();
        current.set(new Scope(category == null ? OrderDbCategory.OTHER : category, phase));
        try {
            return action.get();
        } finally {
            restore(previous);
        }
    }

    public void run(OrderDbCategory category, Runnable action) {
        Scope previous = current.get();
        current.set(new Scope(category == null ? OrderDbCategory.OTHER : category, PaymentPhase.OTHER));
        try {
            action.run();
        } finally {
            restore(previous);
        }
    }

    private void restore(Scope previous) {
        if (previous == null) {
            current.remove();
        } else {
            current.set(previous);
        }
    }

    @FunctionalInterface
    public interface ThrowingSupplier<T> {
        T get() throws Throwable;
    }
}
