package com.mall.coupon.service.impl;

import com.zaxxer.hikari.HikariDataSource;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.redisson.api.RedissonClient;
import org.redisson.config.Config;
import org.redisson.spring.data.connection.RedissonConnectionFactory;
import org.springframework.data.redis.connection.RedisConnection;
import org.springframework.data.redis.connection.RedisServerCommands;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.mock.env.MockEnvironment;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.Statement;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class RedisWalletTrialTest {
    private static final String PROCESS = "a".repeat(40);
    private static final String REPLICATION = "b".repeat(40);
    private final HikariDataSource source = mock();
    private final RedissonClient redisson = mock();
    private final StringRedisTemplate redis = mock();
    private final RedisServerCommands commands = mock();
    private final ResultSet metadata = mock();
    private final Config config = new Config();
    private final MockEnvironment environment = new MockEnvironment()
            .withProperty("GITHUB_ACTIONS", "true")
            .withProperty("RUNNER_ENVIRONMENT", "github-hosted")
            .withProperty("server.address", "127.0.0.1");

    @BeforeEach
    void configure() throws Exception {
        environment.setActiveProfiles("dev", "redis-wallet-trial");
        config.useSingleServer().setAddress("redis://127.0.0.1:23479");
        when(redisson.getConfig()).thenReturn(config);
        when(source.getJdbcUrl()).thenReturn("jdbc:mysql://127.0.0.1:23406/mall_coupon");
        when(redis.getConnectionFactory()).thenReturn(mock(RedissonConnectionFactory.class));
        var connection = mock(RedisConnection.class);
        when(connection.serverCommands()).thenReturn(commands);
        when(redis.execute(org.mockito.ArgumentMatchers.<RedisCallback<String>>any()))
                .thenAnswer(call -> call.<RedisCallback<String>>getArgument(0).doInRedis(connection));
        when(commands.info("server")).thenReturn(properties("run_id", PROCESS));
        when(commands.info("replication")).thenReturn(properties("role", "master",
                "connected_slaves", "0", "master_replid", REPLICATION));
        when(commands.info("cluster")).thenReturn(properties("cluster_enabled", "0"));
        when(commands.getConfig("appendonly")).thenReturn(properties("appendonly", "yes"));
        when(commands.getConfig("appendfsync")).thenReturn(properties("appendfsync", "always"));
        when(commands.getConfig("maxmemory-policy")).thenReturn(properties("maxmemory-policy", "noeviction"));
        var jdbc = mock(Connection.class);
        var statement = mock(Statement.class);
        when(source.getConnection()).thenReturn(jdbc);
        when(jdbc.createStatement()).thenReturn(statement);
        when(statement.executeQuery(anyString())).thenReturn(metadata);
        var columns = mock(ResultSetMetaData.class);
        when(columns.getColumnCount()).thenReturn(1);
        when(metadata.getMetaData()).thenReturn(columns);
        when(metadata.next()).thenReturn(true, false);
        when(metadata.getBoolean(1)).thenReturn(true);
    }

    @Test
    void standaloneHostedStackPinsTheObservedProcessAndReplication() {
        assertEquals(PROCESS + ":" + REPLICATION, require(64));
    }

    @Test
    void competingProfilesAndNonHostedOrMismatchedListenersAreRejected() {
        for (String profile : new String[]{"direct-wallet-trial", "sharding", "ha", "cluster"}) {
            environment.setActiveProfiles("dev", "redis-wallet-trial", profile);
            assertThrows(IllegalStateException.class, () -> require(64));
        }
        environment.setActiveProfiles("dev", "redis-wallet-trial");
        environment.setProperty("RUNNER_ENVIRONMENT", "self-hosted");
        assertThrows(IllegalStateException.class, () -> require(64));
        environment.setProperty("RUNNER_ENVIRONMENT", "github-hosted");
        config.useSingleServer().setAddress("redis://127.0.0.1:24479");
        assertThrows(IllegalStateException.class, () -> require(64));
        config.useSingleServer().setAddress("redis://127.0.0.1:23479").setDatabase(1);
        assertThrows(IllegalStateException.class, () -> require(64));
    }

    @Test
    void profileRequiresABoundedSingleTemplateLane() {
        assertThrows(IllegalStateException.class, () -> require(257));
        environment.setProperty("mall.coupon.issue.bucket-count", "2");
        assertThrows(IllegalStateException.class, () -> require(64));
    }

    @Test
    void aDifferentProcessOrUnsafeFsyncCannotSupportSeeding() throws Exception {
        when(commands.info("server")).thenReturn(properties("run_id", PROCESS), properties("run_id", REPLICATION));
        assertThrows(IllegalStateException.class, () -> require(64));
        when(metadata.next()).thenReturn(true, false);
        when(commands.info("server")).thenReturn(properties("run_id", PROCESS));
        when(commands.getConfig("appendfsync")).thenReturn(properties("appendfsync", "everysec"));
        assertThrows(IllegalStateException.class, () -> require(64));
    }

    @Test
    void originalKeySchemaIsRequired() throws Exception {
        when(metadata.getBoolean(1)).thenReturn(false);
        assertThrows(IllegalStateException.class, () -> require(64));
    }

    private String require(int batch) {
        return RedisWalletTrial.requireIsolated(source, environment, redis, redisson, batch);
    }

    private static Properties properties(String... entries) {
        var properties = new Properties();
        for (int index = 0; index < entries.length; index += 2) {
            properties.setProperty(entries[index], entries[index + 1]);
        }
        return properties;
    }
}
