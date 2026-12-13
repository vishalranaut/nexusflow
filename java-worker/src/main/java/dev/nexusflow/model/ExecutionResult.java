package dev.nexusflow.model;

import dev.nexusflow.json.JsonValue;

import java.time.Instant;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

/**
 * Immutable outcome of executing a {@link TaskDefinition} or pipeline run.
 */
public final class ExecutionResult {

    private final String taskId;
    private final String workflowId;
    private final String workerId;
    private final boolean success;
    private final TaskStatus status;
    private final JsonValue output;
    private final String errorMessage;
    private final String errorCode;
    private final long durationMs;
    private final long recordsProcessed;
    private final long recordsFailed;
    private final Instant startedAt;
    private final Instant completedAt;
    private final Map<String, Double> metrics;

    private ExecutionResult(Builder builder) {
        this.taskId = Objects.requireNonNull(builder.taskId, "taskId must not be null");
        this.workflowId = builder.workflowId != null ? builder.workflowId : "default";
        this.workerId = builder.workerId != null ? builder.workerId : "local";
        this.success = builder.success;
        this.status = builder.status != null
                ? builder.status
                : (builder.success ? TaskStatus.COMPLETED : TaskStatus.FAILED);
        this.output = builder.output != null ? builder.output : JsonValue.emptyObject();
        this.errorMessage = builder.errorMessage;
        this.errorCode = builder.errorCode;
        this.durationMs = Math.max(0L, builder.durationMs);
        this.recordsProcessed = Math.max(0L, builder.recordsProcessed);
        this.recordsFailed = Math.max(0L, builder.recordsFailed);
        this.startedAt = builder.startedAt != null ? builder.startedAt : Instant.now();
        this.completedAt = builder.completedAt != null ? builder.completedAt : Instant.now();
        this.metrics = Collections.unmodifiableMap(new LinkedHashMap<>(builder.metrics));
    }

    public static Builder builder() {
        return new Builder();
    }

    public String getTaskId() {
        return taskId;
    }

    public String getWorkflowId() {
        return workflowId;
    }

    public String getWorkerId() {
        return workerId;
    }

    public boolean isSuccess() {
        return success;
    }

    public TaskStatus getStatus() {
        return status;
    }

    public JsonValue getOutput() {
        return output;
    }

    public String getErrorMessage() {
        return errorMessage;
    }

    public String getErrorCode() {
        return errorCode;
    }

    public long getDurationMs() {
        return durationMs;
    }

    public long getRecordsProcessed() {
        return recordsProcessed;
    }

    public long getRecordsFailed() {
        return recordsFailed;
    }

    public Instant getStartedAt() {
        return startedAt;
    }

    public Instant getCompletedAt() {
        return completedAt;
    }

    public Map<String, Double> getMetrics() {
        return metrics;
    }

    public JsonValue toJson() {
        JsonValue.ObjectBuilder metricsObj = JsonValue.objectBuilder();
        for (Map.Entry<String, Double> entry : metrics.entrySet()) {
            metricsObj.put(entry.getKey(), entry.getValue());
        }
        return JsonValue.objectBuilder()
                .put("taskId", taskId)
                .put("workflowId", workflowId)
                .put("workerId", workerId)
                .put("success", success)
                .put("status", status.name())
                .put("output", output)
                .put("errorMessage", errorMessage)
                .put("errorCode", errorCode)
                .put("durationMs", durationMs)
                .put("recordsProcessed", recordsProcessed)
                .put("recordsFailed", recordsFailed)
                .put("startedAt", startedAt.toString())
                .put("completedAt", completedAt.toString())
                .put("metrics", metricsObj.build())
                .build();
    }

    public static ExecutionResult fromJson(JsonValue json) {
        if (json == null || !json.isObject()) {
            throw new IllegalArgumentException("ExecutionResult JSON must be an object");
        }
        Builder builder = builder()
                .taskId(json.requireString("taskId"))
                .workflowId(json.getString("workflowId", "default"))
                .workerId(json.getString("workerId", "local"))
                .success(json.getBoolean("success", false))
                .errorMessage(json.getString("errorMessage", null))
                .errorCode(json.getString("errorCode", null))
                .durationMs(json.getLong("durationMs", 0L))
                .recordsProcessed(json.getLong("recordsProcessed", 0L))
                .recordsFailed(json.getLong("recordsFailed", 0L));

        if (json.has("status") && json.get("status").isString()) {
            builder.status(TaskStatus.fromString(json.get("status").asString()));
        }
        if (json.has("output")) {
            builder.output(json.get("output"));
        }
        if (json.has("startedAt") && json.get("startedAt").isString()) {
            builder.startedAt(Instant.parse(json.get("startedAt").asString()));
        }
        if (json.has("completedAt") && json.get("completedAt").isString()) {
            builder.completedAt(Instant.parse(json.get("completedAt").asString()));
        }
        if (json.has("metrics") && json.get("metrics").isObject()) {
            for (Map.Entry<String, JsonValue> entry : json.get("metrics").asObject().entrySet()) {
                if (entry.getValue().isNumber()) {
                    builder.putMetric(entry.getKey(), entry.getValue().asDouble());
                }
            }
        }
        return builder.build();
    }

    public static final class Builder {
        private String taskId;
        private String workflowId = "default";
        private String workerId = "local";
        private boolean success;
        private TaskStatus status;
        private JsonValue output = JsonValue.emptyObject();
        private String errorMessage;
        private String errorCode;
        private long durationMs;
        private long recordsProcessed;
        private long recordsFailed;
        private Instant startedAt;
        private Instant completedAt;
        private final Map<String, Double> metrics = new LinkedHashMap<>();

        private Builder() {
        }

        public Builder taskId(String taskId) {
            this.taskId = taskId;
            return this;
        }

        public Builder workflowId(String workflowId) {
            this.workflowId = workflowId;
            return this;
        }

        public Builder workerId(String workerId) {
            this.workerId = workerId;
            return this;
        }

        public Builder success(boolean success) {
            this.success = success;
            return this;
        }

        public Builder status(TaskStatus status) {
            this.status = status;
            return this;
        }

        public Builder output(JsonValue output) {
            this.output = output;
            return this;
        }

        public Builder errorMessage(String errorMessage) {
            this.errorMessage = errorMessage;
            return this;
        }

        public Builder errorCode(String errorCode) {
            this.errorCode = errorCode;
            return this;
        }

        public Builder durationMs(long durationMs) {
            this.durationMs = durationMs;
            return this;
        }

        public Builder recordsProcessed(long recordsProcessed) {
            this.recordsProcessed = recordsProcessed;
            return this;
        }

        public Builder recordsFailed(long recordsFailed) {
            this.recordsFailed = recordsFailed;
            return this;
        }

        public Builder startedAt(Instant startedAt) {
            this.startedAt = startedAt;
            return this;
        }

        public Builder completedAt(Instant completedAt) {
            this.completedAt = completedAt;
            return this;
        }

        public Builder putMetric(String key, double value) {
            if (key != null && !Double.isNaN(value) && !Double.isInfinite(value)) {
                this.metrics.put(key, value);
            }
            return this;
        }

        public Builder metrics(Map<String, Double> metrics) {
            this.metrics.clear();
            if (metrics != null) {
                metrics.forEach(this::putMetric);
            }
            return this;
        }

        public ExecutionResult build() {
            return new ExecutionResult(this);
        }
    }
}
