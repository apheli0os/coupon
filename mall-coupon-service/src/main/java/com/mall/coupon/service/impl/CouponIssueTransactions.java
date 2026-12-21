package com.mall.coupon.service.impl;

import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.function.Supplier;

@Component
public final class CouponIssueTransactions {
    private final TransactionTemplate local;

    public CouponIssueTransactions(PlatformTransactionManager manager) {
        local = new TransactionTemplate(manager);
        local.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
    }

    public <T> T commit(Supplier<T> changes) {
        return local.execute(status -> changes.get());
    }
}
