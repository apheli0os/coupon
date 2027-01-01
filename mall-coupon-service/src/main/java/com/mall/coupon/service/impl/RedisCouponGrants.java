package com.mall.coupon.service.impl;

import com.mall.common.message.RedisWalletTask;
import com.mall.common.util.IdGenerator;
import com.mall.common.util.LuaScriptExecutor;
import com.mall.coupon.domain.entity.CouponTemplate;
import com.mall.coupon.domain.enums.CouponEnums;
import com.mall.coupon.mapper.CouponIssueMapper.RequestKey;
import com.mall.coupon.service.impl.CouponIssueLedger.Request;
import org.springframework.context.annotation.Profile;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

@Component
@Profile("redis-wallet-trial")
final class RedisCouponGrants {
    static final String UNKNOWN = "UNKNOWN";
    static final String ABSENT = "ABSENT";
    static final String NEW = "NEW:";
    static final String EXPIRED = "EXPIRED:";
    private static final String OK = "OK";
    private static final String RECOVERY = "coupon:redis-wallet:recovery";
    private static final String SCRIPT = "redis/coupon-redis-wallet.lua";
    private final LuaScriptExecutor lua;
    private final IdGenerator ids;
    private final ZoneId clockZone = ZoneId.systemDefault();
    private volatile String seedEpoch;

    RedisCouponGrants(LuaScriptExecutor lua, IdGenerator ids) {
        this.lua = lua;
        this.ids = ids;
    }

    void pinSeedEpoch(String epoch) {
        seedEpoch = epoch;
    }

    String seed(CouponTemplate template) {
        String current = seedEpoch;
        if (current == null) {
            throw new IllegalStateException("Redis coupon seed requires a validated Redis process");
        }
        var epoch = one(template, "seed", template.getTotal().toString(), template.getPerUserLimit().toString(),
                epochSecond(template.getStartTime()), epochSecond(template.getEndTime()), current);
        if (!current.equals(epoch)) {
            throw new IllegalStateException("Redis coupon seed is unconfirmed");
        }
        return epoch;
    }

    void open(CouponTemplate template) {
        requireOk(one(template, "open"));
    }

    void close(CouponTemplate template) {
        requireOk(one(template, "close"));
    }

    boolean published(CouponTemplate template) {
        return OK.equals(one(template, "published"));
    }

    List<String> allocate(CouponTemplate template, List<Request> requests) {
        var args = new ArrayList<String>(3 * requests.size());
        for (var request : requests) {
            args.add(Long.toString(request.buyer()));
            args.add(request.key());
            args.add(Long.toString(ids.nextId()));
        }
        String action = switch (template.getStatus()) {
            case CouponEnums.TEMPLATE_ACTIVE -> "allocate";
            case CouponEnums.TEMPLATE_ENDED -> "replay";
            default -> "draft";
        };
        var result = execute(template, action, args);
        if (result.equals(List.of(UNKNOWN))) {
            return Collections.nCopies(requests.size(), UNKNOWN);
        }
        if (result.size() != requests.size()) {
            throw new DataIntegrityViolationException("Incomplete Redis coupon allocation");
        }
        return result;
    }

    String lookup(CouponTemplate template, long buyer, String key) {
        return one(template, "lookup", identity(buyer, key));
    }

    List<Long> dueTemplates() {
        requireOutsideTransaction();
        return lua.executeStrings(SCRIPT, List.of(RECOVERY, RECOVERY, RECOVERY), "due").stream()
                .map(Long::parseLong).toList();
    }

    List<Grant> pending(CouponTemplate template) {
        return decode(execute(template, "scan", List.of()));
    }

    List<Grant> outstanding(CouponTemplate template, List<RedisWalletTask> tasks) {
        var args = new ArrayList<String>(tasks.size() * 2);
        for (var task : tasks) {
            args.add(identity(task.buyer(), task.requestKey()));
            args.add(Long.toString(task.claimId()));
        }
        return decode(execute(template, "tasks", args));
    }

    private List<Grant> decode(List<String> page) {
        if (page.size() % 2 != 0) {
            throw new IllegalStateException("Redis coupon recovery scan is unconfirmed");
        }
        var pending = new ArrayList<Grant>();
        for (int index = 0; index < page.size(); index += 2) {
            String field = page.get(index);
            int separator = field.indexOf(':');
            if (separator < 1) {
                throw new DataIntegrityViolationException("Invalid Redis coupon recovery field");
            }
            pending.add(grant(Long.parseLong(field.substring(0, separator)),
                    field.substring(separator + 1), page.get(index + 1)));
        }
        return List.copyOf(pending);
    }

    void acknowledge(CouponTemplate template, List<Grant> delivered) {
        var fields = delivered.stream().map(grant -> identity(grant.buyer(), grant.key())).toList();
        requireOk(execute(template, "ack", fields).get(0));
    }

    void expire(CouponTemplate template, Grant grant) {
        requireOk(one(template, "expire", identity(grant.buyer(), grant.key()), Long.toString(grant.id())));
    }

    Grant grant(long buyer, String key, String value) {
        if (value.startsWith(EXPIRED)) {
            value = value.substring(EXPIRED.length());
        }
        int separator = value.indexOf(':');
        long id = Long.parseLong(value.substring(0, separator));
        long seconds = Long.parseLong(value.substring(separator + 1));
        return new Grant(buyer, key, id, LocalDateTime.ofInstant(Instant.ofEpochSecond(seconds), clockZone));
    }

    private String epochSecond(LocalDateTime time) {
        return Long.toString(time.atZone(clockZone).toEpochSecond());
    }

    private static String identity(long buyer, String key) {
        return buyer + ":" + key;
    }

    private static void requireOk(String result) {
        if (!OK.equals(result)) {
            throw new IllegalStateException("Redis coupon operation is unconfirmed");
        }
    }

    private String one(CouponTemplate template, String action, String... args) {
        var result = execute(template, action, List.of(args));
        if (result.size() != 1) {
            throw new DataIntegrityViolationException("Invalid Redis coupon response");
        }
        return result.get(0);
    }

    private List<String> execute(CouponTemplate template, String action, List<String> args) {
        requireOutsideTransaction();
        var parameters = new ArrayList<String>(args.size() + 3);
        parameters.add(action);
        parameters.add(template.getRedisIssueEpoch() == null ? "" : template.getRedisIssueEpoch());
        parameters.add(template.getId().toString());
        parameters.addAll(args);
        String key = "coupon:redis-wallet:{" + template.getId() + "}";
        return lua.executeStrings(SCRIPT, List.of(key, key + ":pending", RECOVERY), parameters.toArray());
    }

    private static void requireOutsideTransaction() {
        if (TransactionSynchronizationManager.isActualTransactionActive()) {
            throw new IllegalStateException("Redis coupon operations require an independent wallet commit");
        }
    }

    record Grant(long buyer, String key, long id, LocalDateTime allocatedAt) {
        RequestKey identity() {
            return new RequestKey(buyer, key);
        }
    }
}
