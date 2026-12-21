package com.mall.order.service;

public enum OrderDbCategory {
    CREATE("create"),
    READ("read"),
    APPLY("apply"),
    PAY("pay"),
    OUTBOX("outbox"),
    OTHER("other");

    private final String tag;

    OrderDbCategory(String tag) {
        this.tag = tag;
    }

    public String tag() {
        return tag;
    }
}
