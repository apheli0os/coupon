package com.mall.gateway.filter;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.admin.Admin;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

public final class CheckoutLagProbe {
    private CheckoutLagProbe() { }

    public static void main(String[] args) throws Exception {
        var output = System.out;
        System.setOut(System.err);
        var client = Admin.create(Map.of(
                "bootstrap.servers", "127.0.0.1:23491,127.0.0.1:23492,127.0.0.1:23493",
                "default.api.timeout.ms", "2000",
                "request.timeout.ms", "1500"));
        var registry = new SimpleMeterRegistry();
        try (var input = new BufferedReader(new InputStreamReader(System.in))) {
            var monitor = new KafkaDeliveryMonitor(client, "seckill-kafka-durable-v1",
                    "order-kafka-durable-v1-group", "seckill-order-created-topic", false, registry);
            output.println("ready");
            while ("read".equals(input.readLine())) {
                try {
                    var sample = monitor.read(System.currentTimeMillis() - 750L, null, TimeUnit.SECONDS.toNanos(2));
                    output.println(sample.lag() + " " + sample.salesLag() + " " + sample.covered() + " " + sample.ready());
                } catch (ExecutionException | TimeoutException ex) {
                    output.println("unavailable");
                }
            }
        } finally {
            registry.close();
            client.close(Duration.ofSeconds(2));
        }
    }
}
