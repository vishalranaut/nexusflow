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
 * Specification of a NexusFlow data processing workflow containing ordered stages
 * and execution policies.
 */
public final class WorkflowSpec {

    /**
     * Declarative configuration of a single stage in a workflow.
     */
    public record StageSpec(
            String name,
            String type,
            JsonValue config,
            boolean enabled) {

        public StageSpec {
            Objects.requireNonNull(name, "Stage name must not be null");
            Objects.requireNonNull(type, "Stage type must not be null");
            config = config != null ? config : JsonValue.emptyObject();
        }

        public JsonValue toJson() {
            return JsonValue.objectBuilder()
                    .put("name", name)
                    .put("type", type)
                    .put("config", config)
                    .put("enabled", enabled)
                    .build();
        }

        public static StageSpec fromJson(JsonValue json) {
            if (json == null || !json.isObject()) {
                throw new IllegalArgumentException("StageSpec JSON must be an object");
            }
            String name = json.requireString("name");
            String type = json.requireString("type");
            JsonValue config = json.has("config") ? json.get("config") : JsonValue.emptyObject();
            boolean enabled = json.getBoolean("enabled", true);
            return new StageSpec(name, type, config, enabled);
        }
    }

    private final String id;
    private final String name;
    private final String version;
    private final String description;
    private final List<StageSpec> stages;
    private final long defaultTimeoutMs;
    private final int maxConcurrency;
    private final Instant createdAt;
    private final Map<String, String> tags;

    private WorkflowSpec(Builder builder) {
        this.id = builder.id != null && !builder.id.isBlank() ? builder.id : UUID.randomUUID().toString();
        this.name = Objects.requireNonNull(builder.name, "Workflow name must not be null");
        this.version = builder.version != null && !builder.version.isBlank() ? builder.version : "1.0.0";
        this.description = builder.description != null ? builder.description : "";
        this.stages = Collections.unmodifiableList(new ArrayList<>(builder.stages));
        this.defaultTimeoutMs = Math.max(1000L, builder.defaultTimeoutMs);
        this.maxConcurrency = Math.max(1, builder.maxConcurrency);
        this.createdAt = builder.createdAt != null ? builder.createdAt : Instant.now();
        this.tags = Collections.unmodifiableMap(new LinkedHashMap<>(builder.tags));
    }

    public static Builder builder() {
        return new Builder();
    }

    public void validate() {
        if (name.isBlank()) {
            throw new IllegalStateException("Workflow name must not be blank");
        }
        if (stages.isEmpty()) {
            throw new IllegalStateException("Workflow '" + name + "' must declare at least one stage");
        }
        for (StageSpec stage : stages) {
            if (stage.name().isBlank() || stage.type().isBlank()) {
                throw new IllegalStateException("Each stage must have a non-blank name and type");
            }
        }
    }

    public String getId() {
        return id;
    }

    public String getName() {
        return name;
    }

    public String getVersion() {
        return version;
    }

    public String getDescription() {
        return description;
    }

    public List<StageSpec> getStages() {
        return stages;
    }

    public long getDefaultTimeoutMs() {
        return defaultTimeoutMs;
    }

    public int getMaxConcurrency() {
        return maxConcurrency;
    }

    public Instant getCreatedAt() {
        return createdAt;
    }

    public Map<String, String> getTags() {
        return tags;
    }

    public JsonValue toJson() {
        JsonValue.ArrayBuilder stageArray = JsonValue.arrayBuilder();
        for (StageSpec stage : stages) {
            stageArray.add(stage.toJson());
        }
        JsonValue.ObjectBuilder tagObj = JsonValue.objectBuilder();
        for (Map.Entry<String, String> entry : tags.entrySet()) {
            tagObj.put(entry.getKey(), entry.getValue());
        }
        return JsonValue.objectBuilder()
                .put("id", id)
                .put("name", name)
                .put("version", version)
                .put("description", description)
                .put("stages", stageArray.build())
                .put("defaultTimeoutMs", defaultTimeoutMs)
                .put("maxConcurrency", maxConcurrency)
                .put("createdAt", createdAt.toString())
                .put("tags", tagObj.build())
                .build();
    }

    public static WorkflowSpec fromJson(JsonValue json) {
        if (json == null || !json.isObject()) {
            throw new IllegalArgumentException("WorkflowSpec JSON must be an object");
        }
        Builder builder = builder()
                .id(json.getString("id", null))
                .name(json.requireString("name"))
                .version(json.getString("version", "1.0.0"))
                .description(json.getString("description", ""))
                .defaultTimeoutMs(json.getLong("defaultTimeoutMs", 60_000L))
                .maxConcurrency(json.getInt("maxConcurrency", 4));

        if (json.has("createdAt") && json.get("createdAt").isString()) {
            builder.createdAt(Instant.parse(json.get("createdAt").asString()));
        }
        if (json.has("stages") && json.get("stages").isArray()) {
            for (JsonValue stageJson : json.get("stages").asArray()) {
                builder.addStage(StageSpec.fromJson(stageJson));
            }
        }
        if (json.has("tags") && json.get("tags").isObject()) {
            for (Map.Entry<String, JsonValue> entry : json.get("tags").asObject().entrySet()) {
                if (entry.getValue().isString()) {
                    builder.putTag(entry.getKey(), entry.getValue().asString());
                }
            }
        }
        return builder.build();
    }

    public static final class Builder {
        private String id;
        private String name;
        private String version = "1.0.0";
        private String description = "";
        private final List<StageSpec> stages = new ArrayList<>();
        private long defaultTimeoutMs = 60_000L;
        private int maxConcurrency = 4;
        private Instant createdAt;
        private final Map<String, String> tags = new LinkedHashMap<>();

        private Builder() {
        }

        public Builder id(String id) {
            this.id = id;
            return this;
        }

        public Builder name(String name) {
            this.name = name;
            return this;
        }

        public Builder version(String version) {
            this.version = version;
            return this;
        }

        public Builder description(String description) {
            this.description = description;
            return this;
        }

        public Builder addStage(StageSpec stage) {
            if (stage != null) {
                this.stages.add(stage);
            }
            return this;
        }

        public Builder stages(List<StageSpec> stages) {
            this.stages.clear();
            if (stages != null) {
                this.stages.addAll(stages);
            }
            return this;
        }

        public Builder defaultTimeoutMs(long defaultTimeoutMs) {
            this.defaultTimeoutMs = defaultTimeoutMs;
            return this;
        }

        public Builder maxConcurrency(int maxConcurrency) {
            this.maxConcurrency = maxConcurrency;
            return this;
        }

        public Builder createdAt(Instant createdAt) {
            this.createdAt = createdAt;
            return this;
        }

        public Builder putTag(String key, String value) {
            if (key != null && value != null) {
                this.tags.put(key, value);
            }
            return this;
        }

        public WorkflowSpec build() {
            return new WorkflowSpec(this);
        }
    }
}
