package dev.nexusflow.worker;

import dev.nexusflow.json.JsonParser;
import dev.nexusflow.json.JsonValue;
import dev.nexusflow.model.DataBatch;
import dev.nexusflow.scheduler.CircuitBreaker;
import dev.nexusflow.scheduler.RetryPolicy;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Objects;

/**
 * HTTP client for communicating with the NexusFlow Rust compute plane.
 * Protected by a {@link CircuitBreaker} and {@link RetryPolicy}, with an
 * optional offline simulation fallback when the Rust engine is unavailable.
 */
public final class RustBridgeClient {

    public record RustComputeResponse(
            boolean fromRemote,
            int statusCode,
            JsonValue body,
            long latencyMs) {
    }

    private final String baseUrl;
    private final HttpClient httpClient;
    private final CircuitBreaker circuitBreaker;
    private final RetryPolicy retryPolicy;
    private final Duration requestTimeout;
    private final boolean allowLocalFallback;

    public RustBridgeClient(String baseUrl) {
        this(
                baseUrl,
                new CircuitBreaker("rust-bridge", 5, 15_000L, 2),
                RetryPolicy.exponential(3, 100L, 2_000L),
                Duration.ofSeconds(10),
                true);
    }

    public RustBridgeClient(
            String baseUrl,
            CircuitBreaker circuitBreaker,
            RetryPolicy retryPolicy,
            Duration requestTimeout,
            boolean allowLocalFallback) {
        this.baseUrl = normalizeUrl(baseUrl);
        this.circuitBreaker = Objects.requireNonNull(circuitBreaker, "circuitBreaker must not be null");
        this.retryPolicy = Objects.requireNonNull(retryPolicy, "retryPolicy must not be null");
        this.requestTimeout = requestTimeout != null ? requestTimeout : Duration.ofSeconds(10);
        this.allowLocalFallback = allowLocalFallback;
        this.httpClient = HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(3))
                .build();
    }

    private static String normalizeUrl(String url) {
        if (url == null || url.isBlank()) {
            return "";
        }
        return url.endsWith("/") ? url.substring(0, url.length() - 1) : url;
    }

    public boolean isRemoteConfigured() {
        return !baseUrl.isBlank();
    }

    public boolean healthCheck() {
        if (!isRemoteConfigured()) {
            return false;
        }
        try {
            HttpRequest request = HttpRequest.newBuilder()
                    .uri(URI.create(baseUrl + "/health"))
                    .timeout(Duration.ofSeconds(2))
                    .GET()
                    .build();
            HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());
            return response.statusCode() >= 200 && response.statusCode() < 300;
        } catch (Exception e) {
            return false;
        }
    }

    public RustComputeResponse submitComputeBatch(String kernelName, DataBatch batch) throws Exception {
        JsonValue payload = JsonValue.objectBuilder()
                .put("kernel", kernelName != null ? kernelName : "default_kernel")
                .put("batch", batch.toJson())
                .build();
        return executeKernel(kernelName, payload);
    }

    public RustComputeResponse executeKernel(String kernelName, JsonValue payload) throws Exception {
        long start = System.nanoTime();
        if (!isRemoteConfigured()) {
            if (allowLocalFallback) {
                return localFallback(kernelName, payload, start);
            }
            throw new IllegalStateException("Rust engine URL is not configured");
        }

        try {
            return circuitBreaker.execute(() -> retryPolicy.execute(() -> {
                HttpRequest request = HttpRequest.newBuilder()
                        .uri(URI.create(baseUrl + "/api/v1/compute"))
                        .timeout(requestTimeout)
                        .header("Content-Type", "application/json")
                        .POST(HttpRequest.BodyPublishers.ofString(payload.toJson()))
                        .build();

                HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());
                if (response.statusCode() >= 500) {
                    throw new IllegalStateException("Rust engine returned HTTP " + response.statusCode());
                }
                long elapsedMs = (System.nanoTime() - start) / 1_000_000L;
                JsonValue parsedBody = response.body() != null && !response.body().isBlank()
                        ? JsonParser.parse(response.body())
                        : JsonValue.emptyObject();
                return new RustComputeResponse(true, response.statusCode(), parsedBody, elapsedMs);
            }));
        } catch (Exception ex) {
            if (allowLocalFallback) {
                return localFallback(kernelName, payload, start);
            }
            throw ex;
        }
    }

    private RustComputeResponse localFallback(String kernelName, JsonValue payload, long startNanos) {
        long elapsedMs = Math.max(0L, (System.nanoTime() - startNanos) / 1_000_000L);
        JsonValue body = JsonValue.objectBuilder()
                .put("mode", "local-fallback")
                .put("kernel", kernelName != null ? kernelName : "default_kernel")
                .put("accepted", true)
                .put("echoPayloadSize", payload.toJson().length())
                .build();
        return new RustComputeResponse(false, 200, body, elapsedMs);
    }

    public CircuitBreaker.Metrics getCircuitBreakerMetrics() {
        return circuitBreaker.getMetrics();
    }

    public String getBaseUrl() {
        return baseUrl;
    }
}
