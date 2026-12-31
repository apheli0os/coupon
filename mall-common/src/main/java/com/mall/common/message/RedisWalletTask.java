package com.mall.common.message;

public record RedisWalletTask(long templateId, long buyer, String requestKey, long claimId) {
}
