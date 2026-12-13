package dev.nexusflow.model;

import dev.nexusflow.json.JsonValue;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.Function;
import java.util.function.Predicate;

/**
 * Immutable batch of structured JSON records flowing through a NexusFlow pipeline.
 */
public final class DataBatch {

    private final String batchId;
    private final String workflowId;
    private final String taskId;
    private final String schemaVersion;
    private final String partitionKey;
    private final Instant createdAt;
    private final List<JsonValue> records;
    private final Map<String, String> attributes;

    private DataBatch(Builder builder) {
        this.batchId = builder.batchId != null && !builder.batchId.isBlank() ? builder.batchId : UUID.randomUUID().toString();
        this.workflowId = builder.workflowId != null ? builder.workflowId : "default";
        this.taskId = builder.taskId != null ? builder.taskId : "ad-hoc";
        this.schemaVersion = builder.schemaVersion != null ? builder.schemaVersion : "1.0";
        this.partitionKey = builder.partitionKey != null ? builder.partitionKey : this.batchId;
        this.createdAt = builder.createdAt != null ? builder.createdAt : Instant.now();
        this.records = Collections.unmodifiableList(new ArrayList<>(builder.records));
        this.attributes = Collections.unmodifiableMap(new LinkedHashMap<>(builder.attributes));
    }

    public static Builder builder() {
        return new Builder();
    }

    public static DataBatch of(List<JsonValue> records) {
        return builder().records(records).build();
    }

    public Builder toBuilder() {
        return new Builder(this);
    }

    public DataBatch withRecords(List<JsonValue> newRecords) {
        return toBuilder().records(newRecords).build();
    }

    public DataBatch filter(Predicate<JsonValue> predicate) {
        List<JsonValue> filtered = new ArrayList<>();
        for (JsonValue record : records) {
            if (predicate.test(record)) {
                filtered.add(record);
            }
        }
        return withRecords(filtered);
    }

    public DataBatch map(Function<JsonValue, JsonValue> mapper) {
        List<JsonValue> mapped = new ArrayList<>(records.size());
        for (JsonValue record : records) {
            mapped.add(mapper.apply(record));
        }
        return withRecords(mapped);
    }

    public DataBatch slice(int fromIndex, int toIndex) {
        int safeFrom = Math.max(0, fromIndex);
        int safeTo = Math.min(records.size(), toIndex);
        if (safeFrom >= safeTo) {
            return withRecords(Collections.emptyList());
        }
        return withRecords(records.subList(safeFrom, safeTo));
    }

    public int size() {
        return records.size();
    }

    public boolean isEmpty() {
        return records.isEmpty();
    }

    public String getBatchId() {
        return batchId;
    }

    public String getWorkflowId() {
        return workflowId;
    }

    public String getTaskId() {
        return taskId;
    }

    public String getSchemaVersion() {
        return schemaVersion;
    }

    public String getPartitionKey() {
        return partitionKey;
    }

    public Instant getCreatedAt() {
        return createdAt;
    }

    public List<JsonValue> getRecords() {
        return records;
    }

    public Map<String, String> getAttributes() {
        return attributes;
    }

    public JsonValue toJson() {
        JsonValue.ArrayBuilder arr = JsonValue.arrayBuilder();
        for (JsonValue rec : records) {
            arr.add(rec);
        }
        JsonValue.ObjectBuilder attrObj = JsonValue.objectBuilder();
        for (Map.Entry<String, String> entry : attributes.entrySet()) {
            attrObj.put(entry.getKey(), entry.getValue());
        }
        return JsonValue.objectBuilder()
                .put("batchId", batchId)
                .put("workflowId", workflowId)
                .put("taskId", taskId)
                .put("schemaVersion", schemaVersion)
                .put("partitionKey", partitionKey)
                .put("createdAt", createdAt.toString())
                .put("recordCount", records.size())
                .put("records", arr.build())
                .put("attributes", attrObj.build())
                .build();
    }

    public static DataBatch fromJson(JsonValue json) {
        if (json == null || !json.isObject()) {
            throw new IllegalArgumentException("DataBatch JSON must be an object");
        }
        Builder builder = builder()
                .batchId(json.getString("batchId", null))
                .workflowId(json.getString("workflowId", "default"))
                .taskId(json.getString("taskId", "ad-hoc"))
                .schemaVersion(json.getString("schemaVersion", "1.0"))
                .partitionKey(json.getString("partitionKey", null));

        if (json.has("createdAt") && json.get("createdAt").isString()) {
            builder.createdAt(Instant.parse(json.get("createdAt").asString()));
        }
        if (json.has("records") && json.get("records").isArray()) {
            builder.records(json.get("records").asArray());
        }
        if (json.has("attributes") && json.get("attributes").isObject()) {
            for (Map.Entry<String, JsonValue> entry : json.get("attributes").asObject().entrySet()) {
                if (entry.getValue().isString()) {
                    builder.putAttribute(entry.getKey(), entry.getValue().asString());
                }
            }
        }
        return builder.build();
    }

    public static final class Builder {
        private String batchId;
        private String workflowId = "default";
        private String taskId = "ad-hoc";
        private String schemaVersion = "1.0";
        private String partitionKey;
        private Instant createdAt;
        private final List<JsonValue> records = new ArrayList<>();
        private final Map<String, String> attributes = new LinkedHashMap<>();

        private Builder() {
        }

        private Builder(DataBatch src) {
            this.batchId = src.batchId;
            this.workflowId = src.workflowId;
            this.taskId = src.taskId;
            this.schemaVersion = src.schemaVersion;
            this.partitionKey = src.partitionKey;
            this.createdAt = src.createdAt;
            this.records.addAll(src.records);
            this.attributes.putAll(src.attributes);
        }

        public Builder batchId(String batchId) {
            this.batchId = batchId;
            return this;
        }

        public Builder workflowId(String workflowId) {
            this.workflowId = workflowId;
            return this;
        }

        public Builder taskId(String taskId) {
            this.taskId = taskId;
            return this;
        }

        public Builder schemaVersion(String schemaVersion) {
            this.schemaVersion = schemaVersion;
            return this;
        }

        public Builder partitionKey(String partitionKey) {
            this.partitionKey = partitionKey;
            return this;
        }

        public Builder createdAt(Instant createdAt) {
            this.createdAt = createdAt;
            return this;
        }

        public Builder records(List<JsonValue> records) {
            this.records.clear();
            if (records != null) {
                this.records.addAll(records);
            }
            return this;
        }

        public Builder addRecord(JsonValue record) {
            if (record != null) {
                this.records.add(record);
            }
            return this;
        }

        public Builder putAttribute(String key, String value) {
            if (key != null && value != null) {
                this.attributes.put(key, value);
            }
            return this;
        }

        public DataBatch build() {
            return new DataBatch(this);
        }
    }
}
