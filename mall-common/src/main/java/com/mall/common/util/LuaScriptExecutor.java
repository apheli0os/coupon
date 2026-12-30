package com.mall.common.util;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.io.ClassPathResource;
import org.springframework.core.io.DefaultResourceLoader;
import org.springframework.core.io.ResourceLoader;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.lang.Nullable;
import org.springframework.scripting.support.ResourceScriptSource;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Lua 脚本执行器。按 scriptPath 缓存 DefaultRedisScript 单例，复用脚本内容与 SHA1 摘要，
 * 避免热路径每次请求重复读资源流与重算 SHA1。
 */
@Component
public class LuaScriptExecutor {

    public static final String SCRIPT_COUPON_CLAIM = "lua/coupon_claim.lua";
    public static final String SCRIPT_COUPON_CLAIM_RESOLVE = "lua/coupon_claim_resolve.lua";
    public static final String SCRIPT_COUPON_CLAIM_RETRY = "lua/coupon_claim_retry.lua";
    public static final String SCRIPT_COUPON_PUBLISH = "lua/coupon_publish.lua";
    public static final String SCRIPT_COUPON_ROLLBACK = "lua/coupon_rollback.lua";
    public static final String SCRIPT_COUPON_EXPIRE_COMPENSATE = "lua/coupon_expire_compensate.lua";
    public static final String SCRIPT_COUPON_STOCK_INCR_IF_PRESENT = "lua/coupon_stock_incr_if_present.lua";
    public static final String SCRIPT_COUPON_RECONCILE_STOCK = "lua/coupon_reconcile_stock.lua";
    public static final String SCRIPT_SECKILL = "lua/seckill.lua";
    public static final String SCRIPT_SECKILL_KAFKA_DURABLE = "lua/seckill_kafka_durable.lua";
    public static final String SCRIPT_SECKILL_PUBLISH = "lua/seckill_publish.lua";
    public static final String SCRIPT_SECKILL_RESERVATION_CLAIM = "lua/seckill_reservation_claim.lua";
    public static final String SCRIPT_SECKILL_RESERVATION_CLAIM_BATCH = "lua/seckill_reservation_claim_batch.lua";
    public static final String SCRIPT_SECKILL_RESERVATION_RESOLVE = "lua/seckill_reservation_resolve.lua";
    public static final String SCRIPT_SECKILL_RESERVATION_DUE = "lua/seckill_reservation_due.lua";
    public static final String SCRIPT_SECKILL_RESERVATION_CLAIM_DUE_BATCH = "lua/seckill_reservation_claim_due_batch.lua";
    public static final String SCRIPT_SECKILL_RESERVATION_QUARANTINE = "lua/seckill_reservation_quarantine.lua";
    public static final String SCRIPT_SECKILL_RECOVERY_REGISTER = "lua/seckill_recovery_register.lua";
    public static final String SCRIPT_SECKILL_RESERVATION_COMPLETE = "lua/seckill_reservation_complete.lua";
    public static final String SCRIPT_SECKILL_RESERVATION_COMPLETE_BATCH = "lua/seckill_reservation_complete_batch.lua";
    public static final String SCRIPT_SECKILL_RECEIPT_ARCHIVED = "lua/seckill_receipt_archived.lua";
    public static final String SCRIPT_SECKILL_RECEIPT_ARCHIVED_BATCH = "lua/seckill_receipt_archived_batch.lua";
    public static final String SCRIPT_SECKILL_ROLLBACK = "lua/seckill_rollback.lua";
    public static final String SCRIPT_SECKILL_EXPIRE_COMPENSATE = "lua/seckill_expire_compensate.lua";
    public static final String SCRIPT_SECKILL_CANCEL_ROLLBACK = "lua/seckill_cancel_rollback.lua";
    public static final String SCRIPT_SECKILL_SOLD_STATE = "lua/seckill_sold_state.lua";
    public static final String SCRIPT_TOKEN_CLAIM = "lua/token_claim.lua";

    private static final String REVOCATION_BATCH = "lua/jwt_revocation_batch.lua";
    private static final String HOLD_BATCH = "lua/coupon_issue_hold_batch.lua";
    private final StringRedisTemplate stringRedisTemplate;
    private final boolean pinIssuerScripts;
    private final ClassLoader issuerClassLoader;
    private final Map<String, ScriptMeters> issuerMeters;
    private final Map<String, ScriptEntry> scriptCache = new ConcurrentHashMap<>();

    private record ScriptMeters(Counter loads, Counter calls) {
        private ScriptMeters(MeterRegistry registry, String script) {
            this(registry.counter("mall.redis.issuer.pinned.loads", "script", script),
                    registry.counter("mall.redis.issuer.pinned.calls", "script", script));
        }
    }

    @SuppressWarnings("rawtypes")
    private record ScriptEntry(DefaultRedisScript<List> script, @Nullable Counter pinnedCalls) {
    }

    public LuaScriptExecutor(StringRedisTemplate stringRedisTemplate) {
        this(stringRedisTemplate, false, null, new DefaultResourceLoader());
    }

    @Autowired
    public LuaScriptExecutor(StringRedisTemplate stringRedisTemplate,
                             @Value("${mall.redis.pin-issuer-scripts:false}") boolean pinIssuerScripts,
                             @Nullable MeterRegistry registry, ResourceLoader resources) {
        this.stringRedisTemplate = stringRedisTemplate;
        this.pinIssuerScripts = pinIssuerScripts;
        this.issuerClassLoader = resources.getClassLoader();
        if (registry == null) {
            issuerMeters = Map.of();
        } else {
            issuerMeters = Map.of(REVOCATION_BATCH, new ScriptMeters(registry, "revocation"),
                    HOLD_BATCH, new ScriptMeters(registry, "hold"));
            registry.gauge("mall.redis.issuer.pin.enabled", this, executor -> executor.pinIssuerScripts ? 1 : 0);
        }
    }

    public boolean usesTemplate(StringRedisTemplate redis) {
        return stringRedisTemplate == redis;
    }

    /** 脚本约定返回整型数组，统一转成 List<Long> */
    public List<Long> execute(String scriptPath, List<String> keys, Object... args) {
        List<?> raw = executeRaw(scriptPath, keys, args);
        List<Long> result = new ArrayList<>();
        for (Object item : raw) {
            result.add(item instanceof Number number ? number.longValue() : Long.parseLong(String.valueOf(item)));
        }
        return result;
    }

    public List<String> executeStrings(String scriptPath, List<String> keys, Object... args) {
        return executeRaw(scriptPath, keys, args).stream().map(String::valueOf).toList();
    }

    private List<?> executeRaw(String scriptPath, List<String> keys, Object... args) {
        var entry = resolve(scriptPath);
        Object[] stringArgs = Arrays.stream(args).map(String::valueOf).toArray();
        increment(entry.pinnedCalls());
        List<?> result = stringRedisTemplate.execute(entry.script(), keys, stringArgs);
        return result == null ? List.of() : result;
    }

    @SuppressWarnings("rawtypes")
    DefaultRedisScript<List> getOrLoadScript(String scriptPath) {
        return resolve(scriptPath).script();
    }

    private static void increment(@Nullable Counter counter) {
        if (counter == null) {
            return;
        }
        try {
            counter.increment();
        } catch (RuntimeException ignored) {
            return;
        }
    }

    private ScriptEntry resolve(String path) {
        return scriptCache.computeIfAbsent(path, this::loadScript);
    }

    @SuppressWarnings("rawtypes")
    private ScriptEntry loadScript(String path) {
        var script = new DefaultRedisScript<List>();
        script.setResultType(List.class);
        if (pinIssuerScripts && (REVOCATION_BATCH.equals(path) || HOLD_BATCH.equals(path))) {
            var resource = new ClassPathResource(path, issuerClassLoader);
            try {
                if ("jar".equals(resource.getURL().getProtocol())) {
                    script.setScriptText(resource.getContentAsString(StandardCharsets.UTF_8));
                    var meters = issuerMeters.get(path);
                    if (meters != null) {
                        increment(meters.loads());
                    }
                    return new ScriptEntry(script, meters == null ? null : meters.calls());
                }
            } catch (IOException unavailable) {
                throw new UncheckedIOException("Cannot read issuer script " + path, unavailable);
            }
            script.setScriptSource(new ResourceScriptSource(resource));
        } else {
            script.setScriptSource(new ResourceScriptSource(new ClassPathResource(path)));
        }
        return new ScriptEntry(script, null);
    }

    /** 从脚本结果中取 code 与附加值，缺省为系统错误 */
    public long[] parse(List<Long> result) {
        if (result == null || result.size() < 2) {
            return new long[]{-99L, 0L};
        }
        return new long[]{result.get(0), result.get(1)};
    }
}
