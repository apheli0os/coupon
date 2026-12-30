package com.mall.common.util;

import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.core.io.DefaultResourceLoader;
import org.springframework.data.redis.core.StringRedisTemplate;

import java.io.IOException;
import java.io.InputStream;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.jar.JarEntry;
import java.util.jar.JarOutputStream;

public final class IssuerScriptJar extends URLClassLoader {
    public static final String REVOCATION = "lua/jwt_revocation_batch.lua";
    public static final String HOLD = "lua/coupon_issue_hold_batch.lua";
    static final String SINGLE = "lua/coupon_issue_hold.lua";
    private static final List<String> SCRIPTS = List.of(REVOCATION, HOLD, SINGLE);
    private final Map<String, AtomicInteger> reads = new ConcurrentHashMap<>();
    private final Set<String> unavailable = ConcurrentHashMap.newKeySet();

    public IssuerScriptJar(Path directory) throws IOException {
        super(new URL[]{archive(directory)}, IssuerScriptJar.class.getClassLoader());
    }

    private static URL archive(Path directory) throws IOException {
        Path path = Files.createTempFile(directory, "issuer-", ".jar");
        try (var archive = new JarOutputStream(Files.newOutputStream(path))) {
            for (String name : SCRIPTS) {
                archive.putNextEntry(new JarEntry(name));
                try (var source = IssuerScriptJar.class.getResourceAsStream("/" + name)) {
                    if (source == null) {
                        throw new IOException("Missing script " + name);
                    }
                    source.transferTo(archive);
                }
                archive.closeEntry();
            }
        }
        return path.toUri().toURL();
    }

    public LuaScriptExecutor executor(StringRedisTemplate redis, MeterRegistry registry) {
        return new LuaScriptExecutor(redis, true, registry, new DefaultResourceLoader(this));
    }

    @Override
    public URL getResource(String name) {
        return SCRIPTS.contains(name) ? findResource(name) : super.getResource(name);
    }

    @Override
    public InputStream getResourceAsStream(String name) {
        reads.computeIfAbsent(name, ignored -> new AtomicInteger()).incrementAndGet();
        return unavailable.contains(name) ? null : super.getResourceAsStream(name);
    }

    void unavailable(String name, boolean missing) {
        if (missing) {
            unavailable.add(name);
        } else {
            unavailable.remove(name);
        }
    }

    public int reads(String name) {
        AtomicInteger count = reads.get(name);
        return count == null ? 0 : count.get();
    }
}
