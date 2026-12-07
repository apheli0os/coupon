package com.mall.order.service;

public final class SeckillOrderBatchFailure extends RuntimeException {

    private static final long serialVersionUID = 1L;

    private final int index;

    public SeckillOrderBatchFailure(int index, RuntimeException cause) {
        super(cause.getMessage(), cause);
        this.index = index;
    }

    public int index() {
        return index;
    }
}
