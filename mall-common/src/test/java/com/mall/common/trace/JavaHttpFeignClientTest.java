package com.mall.common.trace;

import com.sun.net.httpserver.HttpServer;
import feign.Request;
import feign.Response;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;

import java.io.InterruptedIOException;
import java.net.InetSocketAddress;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class JavaHttpFeignClientTest {

    @Test
    void executesPooledHttpRequestsSkippingRestrictedHeadersAndPreservingStatusAndBody() throws Exception {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/echo", exchange -> {
            byte[] incoming = exchange.getRequestBody().readAllBytes();
            String trace = exchange.getRequestHeaders().getFirst("X-Trace-Id");
            exchange.getResponseHeaders().add("X-Resp", trace == null ? "none" : trace);
            exchange.sendResponseHeaders(200, incoming.length);
            try (var out = exchange.getResponseBody()) {
                out.write(incoming);
            }
        });
        server.createContext("/busy", exchange -> {
            byte[] payload = "busy".getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(503, payload.length);
            try (var out = exchange.getResponseBody()) {
                out.write(payload);
            }
        });
        server.start();
        var meters = new SimpleMeterRegistry();
        try {
            var client = new JavaHttpFeignClient(meters);
            String base = "http://127.0.0.1:" + server.getAddress().getPort();
            Map<String, Collection<String>> headers = new LinkedHashMap<>();
            headers.put("Host", List.of("ignored.invalid"));
            headers.put("Content-Length", List.of("999"));
            headers.put("Connection", List.of("close"));
            headers.put("Content-Type", List.of("application/json"));
            headers.put("X-Trace-Id", List.of("trace-42"));
            byte[] body = "{\"ok\":true}".getBytes(StandardCharsets.UTF_8);
            Request post = Request.create(Request.HttpMethod.POST, base + "/echo", headers, body, StandardCharsets.UTF_8, null);
            Request.Options options = new Request.Options(1, TimeUnit.SECONDS, 2, TimeUnit.SECONDS, false);

            Response postResp = client.execute(post, options);
            assertEquals(200, postResp.status());
            assertEquals(List.of("trace-42"), List.copyOf(postResp.headers().get("x-resp")));
            assertEquals("{\"ok\":true}", new String(postResp.body().asInputStream().readAllBytes(), StandardCharsets.UTF_8));

            Request get = Request.create(Request.HttpMethod.GET, base + "/busy", Map.of(), null, StandardCharsets.UTF_8, null);
            Response getResp = client.execute(get, options);
            assertEquals(503, getResp.status());
            assertEquals("busy", new String(getResp.body().asInputStream().readAllBytes(), StandardCharsets.UTF_8));

            assertEquals(1.0, meters.get("mall.internal.http.pooled_client.enabled").gauge().value());
            assertEquals(2.0, meters.get("mall.internal.http.pooled_client.requests").counter().count());
        } finally {
            server.stop(0);
            meters.close();
        }
    }

    @Test
    void restoresInterruptFlagAndThrowsInterruptedIoExceptionWhenSendIsInterrupted() {
        var client = new JavaHttpFeignClient(null) {
            @Override
            HttpResponse<byte[]> send(HttpRequest request) throws InterruptedException {
                throw new InterruptedException("stop");
            }
        };
        Request req = Request.create(Request.HttpMethod.GET, "http://127.0.0.1:8081/ping", Map.of(), null, StandardCharsets.UTF_8, null);
        try {
            assertThrows(InterruptedIOException.class, () -> client.execute(req, null));
            assertTrue(Thread.currentThread().isInterrupted());
        } finally {
            Thread.interrupted();
        }
    }
}
