package com.mall.common.trace;

import feign.Client;
import feign.Request;
import feign.Response;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;

import java.io.IOException;
import java.io.InterruptedIOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

public class JavaHttpFeignClient implements Client {

    private static final Set<String> RESTRICTED_HEADERS = Set.of(
            "connection", "content-length", "expect", "host", "upgrade");
    private static final Duration DEFAULT_CONNECT_TIMEOUT = Duration.ofSeconds(2);

    private final HttpClient httpClient;
    private final Counter requests;

    public JavaHttpFeignClient(MeterRegistry meters) {
        this.httpClient = HttpClient.newBuilder()
                .version(HttpClient.Version.HTTP_1_1)
                .followRedirects(HttpClient.Redirect.NEVER)
                .connectTimeout(DEFAULT_CONNECT_TIMEOUT)
                .build();
        if (meters != null) {
            Gauge.builder("mall.internal.http.pooled_client.enabled", () -> 1.0)
                    .strongReference(true)
                    .register(meters);
            this.requests = meters.counter("mall.internal.http.pooled_client.requests");
        } else {
            this.requests = null;
        }
    }

    HttpResponse<byte[]> send(HttpRequest request) throws IOException, InterruptedException {
        return httpClient.send(request, HttpResponse.BodyHandlers.ofByteArray());
    }

    @Override
    public Response execute(Request request, Request.Options options) throws IOException {
        if (requests != null) {
            requests.increment();
        }
        HttpRequest.Builder builder = HttpRequest.newBuilder(URI.create(request.url()));
        if (options != null && options.readTimeoutMillis() > 0) {
            builder.timeout(Duration.ofMillis(options.readTimeoutMillis()));
        }
        for (Map.Entry<String, Collection<String>> entry : request.headers().entrySet()) {
            String name = entry.getKey();
            if (name == null || RESTRICTED_HEADERS.contains(name.toLowerCase(Locale.ROOT))) {
                continue;
            }
            Collection<String> values = entry.getValue();
            if (values == null) {
                continue;
            }
            for (String value : values) {
                if (value != null) {
                    builder.header(name, value);
                }
            }
        }
        byte[] body = request.body();
        HttpRequest.BodyPublisher publisher = body == null || body.length == 0
                ? HttpRequest.BodyPublishers.noBody()
                : HttpRequest.BodyPublishers.ofByteArray(body);
        builder.method(request.httpMethod().name(), publisher);
        HttpResponse<byte[]> response;
        try {
            response = send(builder.build());
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            InterruptedIOException io = new InterruptedIOException("Interrupted waiting for internal HTTP response");
            io.initCause(interrupted);
            throw io;
        }
        Map<String, Collection<String>> headers = new LinkedHashMap<>();
        response.headers().map().forEach((name, values) -> headers.put(name, List.copyOf(values)));
        return Response.builder()
                .status(response.statusCode())
                .reason("")
                .request(request)
                .headers(headers)
                .body(response.body())
                .build();
    }
}
