package com.mall.gateway.config;

import io.lettuce.core.ClientOptions;
import io.lettuce.core.SocketOptions;
import io.lettuce.core.cluster.ClusterClientOptions;
import io.lettuce.core.cluster.ClusterTopologyRefreshOptions;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.connection.lettuce.LettuceClientConfiguration;

import java.time.Duration;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

class GatewayRedisConfigTest {

    @Test
    void publishesOnSchedulerAndRetainsExistingReconnectAndTimeoutSettings() {
        var socket = SocketOptions.builder().connectTimeout(Duration.ofSeconds(2)).build();
        var original = ClientOptions.builder().autoReconnect(false).socketOptions(socket).build();
        var builder = LettuceClientConfiguration.builder().commandTimeout(Duration.ofMillis(900)).clientOptions(original);

        new GatewayRedisConfig().publishRedisSignalsOnScheduler().customize(builder);

        var configured = builder.build();
        var options = configured.getClientOptions().orElseThrow();
        assertTrue(options.isPublishOnScheduler());
        assertEquals(ClientOptions.DisconnectedBehavior.REJECT_COMMANDS, options.getDisconnectedBehavior());
        assertEquals(4096, options.getRequestQueueSize());
        assertFalse(original.isPublishOnScheduler());
        assertFalse(options.isAutoReconnect());
        assertEquals(socket, options.getSocketOptions());
        assertEquals(Duration.ofMillis(900), configured.getCommandTimeout());
    }

    @Test
    void retainsAnExistingSmallerCommandQueue() {
        var builder = LettuceClientConfiguration.builder().clientOptions(ClientOptions.builder().requestQueueSize(64).build());
        new GatewayRedisConfig().publishRedisSignalsOnScheduler().customize(builder);
        assertEquals(64, builder.build().getClientOptions().orElseThrow().getRequestQueueSize());
    }

    @Test
    void retainsClusterTopologyRefreshSettings() {
        var refresh = ClusterTopologyRefreshOptions.builder().enablePeriodicRefresh(Duration.ofSeconds(15)).build();
        var original = ClusterClientOptions.builder().maxRedirects(7).topologyRefreshOptions(refresh).build();
        var builder = LettuceClientConfiguration.builder().clientOptions(original);

        new GatewayRedisConfig().publishRedisSignalsOnScheduler().customize(builder);

        var options = assertInstanceOf(ClusterClientOptions.class, builder.build().getClientOptions().orElseThrow());
        assertTrue(options.isPublishOnScheduler());
        assertEquals(ClientOptions.DisconnectedBehavior.REJECT_COMMANDS, options.getDisconnectedBehavior());
        assertEquals(4096, options.getRequestQueueSize());
        assertEquals(7, options.getMaxRedirects());
        assertEquals(refresh, options.getTopologyRefreshOptions());
    }
}
