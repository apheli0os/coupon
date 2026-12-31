package com.mall.common.util;

import org.junit.jupiter.api.Test;
import org.springframework.core.io.Resource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class LuaScriptExecutorTest {

    @Test
    void bundledScriptRetainsExactSourceForRedisCacheMisses() throws IOException {
        String lua = "return {ARGV[1], '券'}\r\n";
        var resource = mock(Resource.class);
        when(resource.getURL()).thenReturn(URI.create("jar:file:/fixture.jar!/grant.lua").toURL());
        when(resource.lastModified()).thenReturn(40L);
        when(resource.getInputStream()).thenAnswer(call -> bytes(lua));

        var script = LuaScriptExecutor.loadScript(resource);
        var expected = new DefaultRedisScript<>(lua, List.class);
        for (int i = 0; i < 64; i++) {
            assertEquals(expected.getSha1(), script.getSha1());
            assertEquals(lua, script.getScriptAsString());
        }
        assertEquals(List.class, script.getResultType());
        verify(resource, times(1)).getInputStream();
        verify(resource, times(1)).lastModified();
    }

    @Test
    void editableScriptKeepsModificationChecks() throws IOException {
        var resource = mock(Resource.class);
        when(resource.getURL()).thenReturn(URI.create("file:/fixture/grant.lua").toURL());
        when(resource.lastModified()).thenReturn(10L, 20L);
        when(resource.getInputStream()).thenReturn(bytes("return {1}"), bytes("return {2}"));

        var script = LuaScriptExecutor.loadScript(resource);
        String before = script.getSha1();
        String after = script.getSha1();
        assertNotEquals(before, after);
        assertEquals(new DefaultRedisScript<>("return {2}", List.class).getSha1(), after);
        verify(resource, times(2)).getInputStream();
    }

    @Test
    void resourceWithoutUrlCanStillServeItsScript() throws IOException {
        var resource = mock(Resource.class);
        when(resource.getURL()).thenThrow(new IOException("no resource URL"));
        when(resource.getInputStream()).thenAnswer(call -> bytes("return {1}"));
        assertEquals("return {1}", LuaScriptExecutor.loadScript(resource).getScriptAsString());
    }

    private static ByteArrayInputStream bytes(String source) {
        return new ByteArrayInputStream(source.getBytes(StandardCharsets.UTF_8));
    }

    @Test
    void getOrLoadScript_shouldCacheScriptInstancePerPath() {
        StringRedisTemplate redis = mock(StringRedisTemplate.class);
        LuaScriptExecutor executor = new LuaScriptExecutor(redis);

        @SuppressWarnings("rawtypes")
        DefaultRedisScript<List> first = executor.getOrLoadScript(LuaScriptExecutor.SCRIPT_SECKILL);
        @SuppressWarnings("rawtypes")
        DefaultRedisScript<List> second = executor.getOrLoadScript(LuaScriptExecutor.SCRIPT_SECKILL);

        assertSame(first, second, "同一路径的 Lua 脚本对象应被缓存复用，避免每次重读资源和重算 SHA1");
    }
}
