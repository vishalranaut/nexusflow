package dev.nexusflow.api;

import com.sun.net.httpserver.Headers;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import dev.nexusflow.json.JsonParser;
import dev.nexusflow.json.JsonValue;
import dev.nexusflow.model.AuditEvent;
import dev.nexusflow.model.DataBatch;
import dev.nexusflow.model.ExecutionResult;
import dev.nexusflow.model.TaskDefinition;
import dev.nexusflow.model.TaskStatus;
import dev.nexusflow.model.WorkerNode;
import dev.nexusflow.model.WorkflowSpec;
import dev.nexusflow.pipeline.PipelineRunner;
import dev.nexusflow.pipeline.PipelineStage;
import dev.nexusflow.store.InMemoryRepository;
import dev.nexusflow.store.SegmentedEventLog;
import dev.nexusflow.worker.RustBridgeClient;
import dev.nexusflow.worker.WorkerPool;

import java.io.Closeable;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.Executors;

/**
 * Embedded HTTP REST API server built on {@code com.sun.net.httpserver.HttpServer}.
 * Exposes workflow, task, worker, metrics, health, and synchronous pipeline execution endpoints.
 */
public final class HttpApiServer implements Closeable {

    private final HttpServer server;
    private final InMemoryRepository repository;
    private final WorkerPool workerPool;
    private final SegmentedEventLog eventLog;
    private final RustBridgeClient rustBridgeClient;
    private final Instant startedAt = Instant.now();

    public HttpApiServer(
            int port,
            InMemoryRepository repository,
            WorkerPool workerPool,
            SegmentedEventLog eventLog,
            RustBridgeClient rustBridgeClient) throws IOException {
        this.repository = Objects.requireNonNull(repository, "repository must not be null");
        this.workerPool = Objects.requireNonNull(workerPool, "workerPool must not be null");
        this.eventLog = eventLog;
        this.rustBridgeClient = rustBridgeClient;
        this.server = HttpServer.create(new InetSocketAddress(port), 64);
        this.server.setExecutor(Executors.newFixedThreadPool(8, r -> {
            Thread t = new Thread(r);
            t.setName("nexusflow-http-" + t.getId());
            t.setDaemon(true);
            return t;
        }));
        registerRoutes();
    }

    private void registerRoutes() {
        server.createContext("/api/v1/health", this::handleHealth);
        server.createContext("/health", this::handleHealth);
        server.createContext("/api/v1/workflows", this::handleWorkflows);
        server.createContext("/api/v1/tasks", this::handleTasks);
        server.createContext("/api/v1/workers", this::handleWorkers);
        server.createContext("/api/v1/metrics", this::handleMetrics);
        server.createContext("/api/v1/pipeline/run", this::handlePipelineRun);
    }

    public void start() {
        server.start();
    }

    public int getPort() {
        return server.getAddress().getPort();
    }

    private void handleHealth(HttpExchange exchange) throws IOException {
        if (handleCorsPreflight(exchange)) {
            return;
        }
        if (!"GET".equalsIgnoreCase(exchange.getRequestMethod())) {
            sendError(exchange, 405, "Method not allowed");
            return;
        }
        boolean rustReachable = rustBridgeClient != null && rustBridgeClient.healthCheck();
        JsonValue body = JsonValue.objectBuilder()
                .put("status", "UP")
                .put("service", "nexusflow-java-worker")
                .put("startedAt", startedAt.toString())
                .put("workerPoolRunning", workerPool.isRunning())
                .put("rustEngineReachable", rustReachable)
                .build();
        sendJson(exchange, 200, body);
    }

    private void handleWorkflows(HttpExchange exchange) throws IOException {
        if (handleCorsPreflight(exchange)) {
            return;
        }
        try {
            String method = exchange.getRequestMethod().toUpperCase();
            String subPath = extractSubPath(exchange.getRequestURI().getPath(), "/api/v1/workflows");

            if (subPath.isEmpty()) {
                switch (method) {
                    case "GET" -> {
                        List<WorkflowSpec> list = repository.listWorkflows();
                        JsonValue.ArrayBuilder arr = JsonValue.arrayBuilder();
                        for (WorkflowSpec wf : list) {
                            arr.add(wf.toJson());
                        }
                        sendJson(exchange, 200, JsonValue.objectBuilder()
                                .put("count", list.size())
                                .put("workflows", arr.build())
                                .build());
                    }
                    case "POST" -> {
                        JsonValue body = readJsonBody(exchange);
                        WorkflowSpec spec = WorkflowSpec.fromJson(body);
                        repository.saveWorkflow(spec);
                        appendAudit("WORKFLOW_CREATED", "WORKFLOW", spec.getId(), JsonValue.objectBuilder()
                                .put("name", spec.getName()).build());
                        sendJson(exchange, 201, spec.toJson());
                    }
                    default -> sendError(exchange, 405, "Method not allowed");
                }
                return;
            }

            Optional<WorkflowSpec> existing = repository.findWorkflow(subPath);
            switch (method) {
                case "GET" -> {
                    if (existing.isEmpty()) {
                        sendError(exchange, 404, "Workflow not found: " + subPath);
                    } else {
                        sendJson(exchange, 200, existing.get().toJson());
                    }
                }
                case "DELETE" -> {
                    if (repository.deleteWorkflow(subPath)) {
                        appendAudit("WORKFLOW_DELETED", "WORKFLOW", subPath, JsonValue.emptyObject());
                        sendJson(exchange, 200, JsonValue.objectBuilder()
                                .put("deleted", true)
                                .put("id", subPath)
                                .build());
                    } else {
                        sendError(exchange, 404, "Workflow not found: " + subPath);
                    }
                }
                default -> sendError(exchange, 405, "Method not allowed");
            }
        } catch (IllegalArgumentException | IllegalStateException | JsonParser.JsonParseException ex) {
            sendError(exchange, 400, ex.getMessage());
        } catch (Exception ex) {
            sendError(exchange, 500, "Internal error: " + ex.getMessage());
        }
    }

    private void handleTasks(HttpExchange exchange) throws IOException {
        if (handleCorsPreflight(exchange)) {
            return;
        }
        try {
            String method = exchange.getRequestMethod().toUpperCase();
            String subPath = extractSubPath(exchange.getRequestURI().getPath(), "/api/v1/tasks");

            if (subPath.isEmpty()) {
                switch (method) {
                    case "GET" -> {
                        Map<String, String> query = parseQuery(exchange.getRequestURI().getRawQuery());
                        TaskStatus status = query.containsKey("status")
                                ? TaskStatus.fromString(query.get("status"))
                                : null;
                        String wfId = query.get("workflowId");
                        int offset = parseIntOrDefault(query.get("offset"), 0);
                        int limit = parseIntOrDefault(query.get("limit"), 100);
                        List<TaskDefinition> tasks = repository.listTasks(status, wfId, offset, limit);
                        JsonValue.ArrayBuilder arr = JsonValue.arrayBuilder();
                        for (TaskDefinition t : tasks) {
                            arr.add(t.toJson());
                        }
                        sendJson(exchange, 200, JsonValue.objectBuilder()
                                .put("count", tasks.size())
                                .put("tasks", arr.build())
                                .build());
                    }
                    case "POST" -> {
                        JsonValue body = readJsonBody(exchange);
                        TaskDefinition task = TaskDefinition.fromJson(body);
                        workerPool.submit(task);
                        TaskDefinition stored = repository.findTask(task.getId()).orElse(task);
                        sendJson(exchange, 202, stored.toJson());
                    }
                    default -> sendError(exchange, 405, "Method not allowed");
                }
                return;
            }

            Optional<TaskDefinition> existing = repository.findTask(subPath);
            switch (method) {
                case "GET" -> {
                    if (existing.isEmpty()) {
                        sendError(exchange, 404, "Task not found: " + subPath);
                    } else {
                        JsonValue.ObjectBuilder resp = JsonValue.objectBuilder()
                                .put("task", existing.get().toJson());
                        Optional<ExecutionResult> result = repository.findResult(subPath);
                        result.ifPresent(r -> resp.put("result", r.toJson()));
                        sendJson(exchange, 200, resp.build());
                    }
                }
                case "DELETE" -> {
                    if (existing.isEmpty()) {
                        sendError(exchange, 404, "Task not found: " + subPath);
                        return;
                    }
                    boolean cancelled = workerPool.cancel(subPath);
                    boolean deleted = repository.deleteTask(subPath);
                    sendJson(exchange, 200, JsonValue.objectBuilder()
                            .put("id", subPath)
                            .put("cancelled", cancelled)
                            .put("deleted", deleted)
                            .build());
                }
                default -> sendError(exchange, 405, "Method not allowed");
            }
        } catch (IllegalArgumentException | IllegalStateException | JsonParser.JsonParseException ex) {
            sendError(exchange, 400, ex.getMessage());
        } catch (Exception ex) {
            sendError(exchange, 500, "Internal error: " + ex.getMessage());
        }
    }

    private void handleWorkers(HttpExchange exchange) throws IOException {
        if (handleCorsPreflight(exchange)) {
            return;
        }
        try {
            String method = exchange.getRequestMethod().toUpperCase();
            String subPath = extractSubPath(exchange.getRequestURI().getPath(), "/api/v1/workers");

            if (subPath.isEmpty()) {
                switch (method) {
                    case "GET" -> {
                        List<WorkerNode> workers = repository.listWorkers();
                        JsonValue.ArrayBuilder arr = JsonValue.arrayBuilder();
                        for (WorkerNode w : workers) {
                            arr.add(w.toJson());
                        }
                        sendJson(exchange, 200, JsonValue.objectBuilder()
                                .put("count", workers.size())
                                .put("workers", arr.build())
                                .build());
                    }
                    case "POST" -> {
                        JsonValue body = readJsonBody(exchange);
                        WorkerNode node = WorkerNode.fromJson(body);
                        repository.saveWorker(node);
                        sendJson(exchange, 200, node.toJson());
                    }
                    default -> sendError(exchange, 405, "Method not allowed");
                }
                return;
            }

            if ("GET".equals(method)) {
                Optional<WorkerNode> node = repository.findWorker(subPath);
                if (node.isEmpty()) {
                    sendError(exchange, 404, "Worker not found: " + subPath);
                } else {
                    sendJson(exchange, 200, node.get().toJson());
                }
            } else {
                sendError(exchange, 405, "Method not allowed");
            }
        } catch (IllegalArgumentException | JsonParser.JsonParseException ex) {
            sendError(exchange, 400, ex.getMessage());
        } catch (Exception ex) {
            sendError(exchange, 500, "Internal error: " + ex.getMessage());
        }
    }

    private void handleMetrics(HttpExchange exchange) throws IOException {
        if (handleCorsPreflight(exchange)) {
            return;
        }
        if (!"GET".equalsIgnoreCase(exchange.getRequestMethod())) {
            sendError(exchange, 405, "Method not allowed");
            return;
        }
        JsonValue.ObjectBuilder metrics = JsonValue.objectBuilder()
                .put("repository", repository.summaryMetrics())
                .put("workerPool", workerPool.getPoolMetrics());

        if (rustBridgeClient != null) {
            var cb = rustBridgeClient.getCircuitBreakerMetrics();
            metrics.put("rustBridge", JsonValue.objectBuilder()
                    .put("baseUrl", rustBridgeClient.getBaseUrl())
                    .put("circuitState", cb.state().name())
                    .put("totalCalls", cb.totalCalls())
                    .put("totalFailures", cb.totalFailures())
                    .put("totalRejected", cb.totalRejected())
                    .build());
        }
        if (eventLog != null) {
            metrics.put("eventLog", JsonValue.objectBuilder()
                    .put("lastSequenceId", eventLog.getLastSequenceId())
                    .put("segmentCount", eventLog.segmentCount())
                    .build());
        }
        sendJson(exchange, 200, metrics.build());
    }

    private void handlePipelineRun(HttpExchange exchange) throws IOException {
        if (handleCorsPreflight(exchange)) {
            return;
        }
        if (!"POST".equalsIgnoreCase(exchange.getRequestMethod())) {
            sendError(exchange, 405, "Method not allowed");
            return;
        }
        try {
            JsonValue body = readJsonBody(exchange);
            DataBatch batch;
            if (body.has("batch") && body.get("batch").isObject()) {
                batch = DataBatch.fromJson(body.get("batch"));
            } else if (body.has("records") && body.get("records").isArray()) {
                batch = DataBatch.builder()
                        .workflowId(body.getString("workflowId", "ad-hoc"))
                        .records(body.get("records").asArray())
                        .build();
            } else {
                throw new IllegalArgumentException("Request must include 'batch' or 'records'");
            }

            PipelineRunner runner;
            if (body.has("stages") && body.get("stages").isArray()) {
                WorkflowSpec.Builder wb = WorkflowSpec.builder().name("ad-hoc-pipeline");
                for (JsonValue stageJson : body.get("stages").asArray()) {
                    wb.addStage(WorkflowSpec.StageSpec.fromJson(stageJson));
                }
                runner = PipelineRunner.fromWorkflow(wb.build());
            } else if (body.has("workflowId") && body.get("workflowId").isString()) {
                String wfId = body.get("workflowId").asString();
                WorkflowSpec spec = repository.findWorkflow(wfId)
                        .orElseThrow(() -> new IllegalArgumentException("Unknown workflowId: " + wfId));
                runner = PipelineRunner.fromWorkflow(spec);
            } else {
                throw new IllegalArgumentException("Request must include 'stages' or a valid 'workflowId'");
            }

            PipelineRunner.PipelineReport report = runner.run(batch);
            appendAudit("PIPELINE_EXECUTED", "PIPELINE", report.runId(), JsonValue.objectBuilder()
                    .put("workflowId", report.workflowId())
                    .put("outputRecords", report.outputBatch().size())
                    .put("durationMs", report.totalDurationMs())
                    .build());
            sendJson(exchange, 200, report.toJson());
        } catch (PipelineStage.StageException ex) {
            sendError(exchange, 422, ex.getMessage());
        } catch (IllegalArgumentException | IllegalStateException | JsonParser.JsonParseException ex) {
            sendError(exchange, 400, ex.getMessage());
        } catch (Exception ex) {
            sendError(exchange, 500, "Internal error: " + ex.getMessage());
        }
    }

    private void appendAudit(String eventType, String entityType, String entityId, JsonValue details) {
        if (eventLog == null) {
            return;
        }
        try {
            eventLog.append(AuditEvent.builder()
                    .eventType(eventType)
                    .entityType(entityType)
                    .entityId(entityId)
                    .actor("http-api")
                    .details(details)
                    .build());
        } catch (IOException ignored) {
        }
    }

    private static boolean handleCorsPreflight(HttpExchange exchange) throws IOException {
        Headers headers = exchange.getResponseHeaders();
        headers.set("Access-Control-Allow-Origin", "*");
        headers.set("Access-Control-Allow-Methods", "GET, POST, PUT, DELETE, OPTIONS");
        headers.set("Access-Control-Allow-Headers", "Content-Type, Authorization");
        if ("OPTIONS".equalsIgnoreCase(exchange.getRequestMethod())) {
            exchange.sendResponseHeaders(204, -1);
            exchange.close();
            return true;
        }
        return false;
    }

    private static JsonValue readJsonBody(HttpExchange exchange) throws IOException {
        try (InputStream is = exchange.getRequestBody()) {
            byte[] bytes = is.readAllBytes();
            String raw = new String(bytes, StandardCharsets.UTF_8);
            if (raw.isBlank()) {
                return JsonValue.emptyObject();
            }
            return JsonParser.parse(raw);
        }
    }

    private static void sendJson(HttpExchange exchange, int statusCode, JsonValue body) throws IOException {
        byte[] bytes = body.toJson().getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "application/json; charset=utf-8");
        exchange.sendResponseHeaders(statusCode, bytes.length);
        try (OutputStream os = exchange.getResponseBody()) {
            os.write(bytes);
        }
    }

    private static void sendError(HttpExchange exchange, int statusCode, String message) throws IOException {
        JsonValue err = JsonValue.objectBuilder()
                .put("error", message != null ? message : "Unknown error")
                .put("status", statusCode)
                .put("timestamp", Instant.now().toString())
                .build();
        sendJson(exchange, statusCode, err);
    }

    private static String extractSubPath(String fullPath, String prefix) {
        if (fullPath == null || !fullPath.startsWith(prefix)) {
            return "";
        }
        String rest = fullPath.substring(prefix.length());
        if (rest.startsWith("/")) {
            rest = rest.substring(1);
        }
        if (rest.endsWith("/")) {
            rest = rest.substring(0, rest.length() - 1);
        }
        return rest;
    }

    private static Map<String, String> parseQuery(String rawQuery) {
        Map<String, String> params = new LinkedHashMap<>();
        if (rawQuery == null || rawQuery.isBlank()) {
            return params;
        }
        for (String pair : rawQuery.split("&")) {
            int eq = pair.indexOf('=');
            if (eq > 0) {
                String key = URLDecoder.decode(pair.substring(0, eq), StandardCharsets.UTF_8);
                String val = URLDecoder.decode(pair.substring(eq + 1), StandardCharsets.UTF_8);
                params.put(key, val);
            }
        }
        return params;
    }

    private static int parseIntOrDefault(String value, int defaultVal) {
        if (value == null || value.isBlank()) {
            return defaultVal;
        }
        try {
            return Integer.parseInt(value.trim());
        } catch (NumberFormatException e) {
            return defaultVal;
        }
    }

    @Override
    public void close() {
        server.stop(1);
    }
}
