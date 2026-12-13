package dev.nexusflow.model;

import dev.nexusflow.json.JsonValue;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

/**
 * Immutable definition and runtime metadata for a unit of work in NexusFlow.
 */
public final class TaskDefinition {

    public static final int MIN_PRIORITY = 1;
    public static final int MAX_PRIORITY = 10;
    public static final int DEFAULT_PRIORITY = 5;
    public static final long DEFAULT_TIMEOUT_MS = 30_000L;
    public static final int DEFAULT_MAX_RETRIES = 3;

    private final String id;
    private final String workflowId;
    private final String name;
    private final String stageType;
    private final int priority;
    private final JsonValue payload;
    private final List<String> dependencies;
    private final int maxRetries;
    private final long timeoutMs;
    private final Instant createdAt;
    private final Instant updatedAt;
    private final TaskStatus status;
    private final String assignedWorkerId;
    private final int attemptCount;
    private final String partitionKey;
    private final Map<String, String> metadata;

    private TaskDefinition(Builder builder) {
        this.id = builder.id != null && !builder.id.isBlank() ? builder.id : UUID.randomUUID().toString();
        this.workflowId = builder.workflowId != null ? builder.workflowId : "default";
        this.name = Objects.requireNonNull(builder.name, "Task name must not be null");
        this.stageType = builder.stageType != null && !builder.stageType.isBlank() ? builder.stageType : "PIPELINE";
        this.priority = clampPriority(builder.priority);
        this.payload = builder.payload != null ? builder.payload : JsonValue.emptyObject();
        this.dependencies = Collections.unmodifiableList(new ArrayList<>(builder.dependencies));
        this.maxRetries = Math.max(0, builder.maxRetries);
        this.timeoutMs = Math.max(100L, builder.timeoutMs);
        this.createdAt = builder.createdAt != null ? builder.createdAt : Instant.now();
        this.updatedAt = builder.updatedAt != null ? builder.updatedAt : this.createdAt;
        this.status = builder.status != null ? builder.status : TaskStatus.PENDING;
        this.assignedWorkerId = builder.assignedWorkerId;
        this.attemptCount = Math.max(0, builder.attemptCount);
        this.partitionKey = builder.partitionKey != null && !builder.partitionKey.isBlank() ? builder.partitionKey : this.id;
        this.metadata = Collections.unmodifiableMap(new LinkedHashMap<>(builder.metadata));
    }

    private static int clampPriority(int p) {
        return Math.max(MIN_PRIORITY, Math.min(MAX_PRIORITY, p));
    }

    public static Builder builder() {
        return new Builder();
    }

    public Builder toBuilder() {
        return new Builder(this);
    }

    public TaskDefinition withStatus(TaskStatus newStatus, String workerId, int newAttemptCount) {
        return toBuilder()
                .status(newStatus)
                .assignedWorkerId(workerId)
                .attemptCount(newAttemptCount)
                .updatedAt(Instant.now())
                .build();
    }

    public String getId() {
        return id;
    }

    public String getWorkflowId() {
        return workflowId;
    }

    public String getName() {
        return name;
    }

    public String getStageType() {
        return stageType;
    }

    public int getPriority() {
        return priority;
    }

    public JsonValue getPayload() {
        return payload;
    }

    public List<String> getDependencies() {
        return dependencies;
    }

    public int getMaxRetries() {
        return maxRetries;
    }

    public long getTimeoutMs() {
        return timeoutMs;
    }

    public Instant getCreatedAt() {
        return createdAt;
    }

    public Instant getUpdatedAt() {
        return updatedAt;
    }

    public TaskStatus getStatus() {
        return status;
    }

    public String getAssignedWorkerId() {
        return assignedWorkerId;
    }

    public int getAttemptCount() {
        return attemptCount;
    }

    public String getPartitionKey() {
        return partitionKey;
    }

    public Map<String, String> getMetadata() {
        return metadata;
    }

    public JsonValue toJson() {
        JsonValue.ArrayBuilder depsArray = JsonValue.arrayBuilder();
        for (String dep : dependencies) {
            depsArray.add(dep);
        }
        JsonValue.ObjectBuilder metaObj = JsonValue.objectBuilder();
        for (Map.Entry<String, String> entry : metadata.entrySet()) {
            metaObj.put(entry.getKey(), entry.getValue());
        }
        return JsonValue.objectBuilder()
                .put("id", id)
                .put("workflowId", workflowId)
                .put("name", name)
                .put("stageType", stageType)
                .put("priority", priority)
                .put("payload", payload)
                .put("dependencies", depsArray.build())
                .put("maxRetries", maxRetries)
                .put("timeoutMs", timeoutMs)
                .put("createdAt", createdAt.toString())
                .put("updatedAt", updatedAt.toString())
                .put("status", status.name())
                .put("assignedWorkerId", assignedWorkerId)
                .put("attemptCount", attemptCount)
                .put("partitionKey", partitionKey)
                .put("metadata", metaObj.build())
                .build();
    }

    public static TaskDefinition fromJson(JsonValue json) {
        if (json == null || !json.isObject()) {
            throw new IllegalArgumentException("TaskDefinition JSON must be an object");
        }
        Builder builder = builder()
                .id(json.getString("id", null))
                .workflowId(json.getString("workflowId", "default"))
                .name(json.getString("name", "unnamed-task"))
                .stageType(json.getString("stageType", "PIPELINE"))
                .priority(json.getInt("priority", DEFAULT_PRIORITY))
                .maxRetries(json.getInt("maxRetries", DEFAULT_MAX_RETRIES))
                .timeoutMs(json.getLong("timeoutMs", DEFAULT_TIMEOUT_MS))
                .attemptCount(json.getInt("attemptCount", 0))
                .partitionKey(json.getString("partitionKey", null));

        if (json.has("payload") && !json.get("payload").isNull()) {
            builder.payload(json.get("payload"));
        }
        if (json.has("dependencies")) {
            builder.dependencies(json.getStringList("dependencies"));
        }
        if (json.has("status") && json.get("status").isString()) {
            builder.status(TaskStatus.fromString(json.get("status").asString()));
        }
        if (json.has("assignedWorkerId") && json.get("assignedWorkerId").isString()) {
            builder.assignedWorkerId(json.get("assignedWorkerId").asString());
        }
        if (json.has("createdAt") && json.get("createdAt").isString()) {
            builder.createdAt(Instant.parse(json.get("createdAt").asString()));
        }
        if (json.has("updatedAt") && json.get("updatedAt").isString()) {
            builder.updatedAt(Instant.parse(json.get("updatedAt").asString()));
        }
        if (json.has("metadata") && json.get("metadata").isObject()) {
            for (Map.Entry<String, JsonValue> entry : json.get("metadata").asObject().entrySet()) {
                if (entry.getValue().isString()) {
                    builder.putMetadata(entry.getKey(), entry.getValue().asString());
                } else {
                    builder.putMetadata(entry.getKey(), entry.getValue().toJson());
                }
            }
        }
        return builder.build();
    }

    public static final class Builder {
        private String id;
        private String workflowId = "default";
        private String name = "unnamed-task";
        private String stageType = "PIPELINE";
        private int priority = DEFAULT_PRIORITY;
        private JsonValue payload = JsonValue.emptyObject();
        private final List<String> dependencies = new ArrayList<>();
        private int maxRetries = DEFAULT_MAX_RETRIES;
        private long timeoutMs = DEFAULT_TIMEOUT_MS;
        private Instant createdAt;
        private Instant updatedAt;
        private TaskStatus status = TaskStatus.PENDING;
        private String assignedWorkerId;
        private int attemptCount = 0;
        private String partitionKey;
        private final Map<String, String> metadata = new LinkedHashMap<>();

        private Builder() {
        }

        private Builder(TaskDefinition src) {
            this.id = src.id;
            this.workflowId = src.workflowId;
            this.name = src.name;
            this.stageType = src.stageType;
            this.priority = src.priority;
            this.payload = src.payload;
            this.dependencies.addAll(src.dependencies);
            this.maxRetries = src.maxRetries;
            this.timeoutMs = src.timeoutMs;
            this.createdAt = src.createdAt;
            this.updatedAt = src.updatedAt;
            this.status = src.status;
            this.assignedWorkerId = src.assignedWorkerId;
            this.attemptCount = src.attemptCount;
            this.partitionKey = src.partitionKey;
            this.metadata.putAll(src.metadata);
        }

        public Builder id(String id) {
            this.id = id;
            return this;
        }

        public Builder workflowId(String workflowId) {
            this.workflowId = workflowId;
            return this;
        }

        public Builder name(String name) {
            this.name = name;
            return this;
        }

        public Builder stageType(String stageType) {
            this.stageType = stageType;
            return this;
        }

        public Builder priority(int priority) {
            this.priority = priority;
            return this;
        }

        public Builder payload(JsonValue payload) {
            this.payload = payload;
            return this;
        }

        public Builder dependencies(List<String> dependencies) {
            this.dependencies.clear();
            if (dependencies != null) {
                this.dependencies.addAll(dependencies);
            }
            return this;
        }

        public Builder addDependency(String dependencyId) {
            if (dependencyId != null && !dependencyId.isBlank()) {
                this.dependencies.add(dependencyId);
            }
            return this;
        }

        public Builder maxRetries(int maxRetries) {
            this.maxRetries = maxRetries;
            return this;
        }

        public Builder timeoutMs(long timeoutMs) {
            this.timeoutMs = timeoutMs;
            return this;
        }

        public Builder createdAt(Instant createdAt) {
            this.createdAt = createdAt;
            return this;
        }

        public Builder updatedAt(Instant updatedAt) {
            this.updatedAt = updatedAt;
            return this;
        }

        public Builder status(TaskStatus status) {
            this.status = status;
            return this;
        }

        public Builder assignedWorkerId(String assignedWorkerId) {
            this.assignedWorkerId = assignedWorkerId;
            return this;
        }

        public Builder attemptCount(int attemptCount) {
            this.attemptCount = attemptCount;
            return this;
        }

        public Builder partitionKey(String partitionKey) {
            this.partitionKey = partitionKey;
            return this;
        }

        public Builder metadata(Map<String, String> metadata) {
            this.metadata.clear();
            if (metadata != null) {
                this.metadata.putAll(metadata);
            }
            return this;
        }

        public Builder putMetadata(String key, String value) {
            if (key != null && value != null) {
                this.metadata.put(key, value);
            }
            return this;
        }

        public TaskDefinition build() {
            return new TaskDefinition(this);
        }
    }
}
