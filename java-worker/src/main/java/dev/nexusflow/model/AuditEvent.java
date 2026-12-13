package dev.nexusflow.model;

import dev.nexusflow.json.JsonValue;

import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

/**
 * Immutable audit log event persisted by {@code SegmentedEventLog}.
 */
public final class AuditEvent {

    public enum Severity {
        INFO,
        WARN,
        ERROR
    }

    private final long sequenceId;
    private final String eventId;
    private final Instant timestamp;
    private final String eventType;
    private final String entityType;
    private final String entityId;
    private final String actor;
    private final Severity severity;
    private final JsonValue details;

    private AuditEvent(Builder builder) {
        this.sequenceId = builder.sequenceId;
        this.eventId = builder.eventId != null && !builder.eventId.isBlank() ? builder.eventId : UUID.randomUUID().toString();
        this.timestamp = builder.timestamp != null ? builder.timestamp : Instant.now();
        this.eventType = Objects.requireNonNull(builder.eventType, "eventType must not be null");
        this.entityType = builder.entityType != null ? builder.entityType : "SYSTEM";
        this.entityId = builder.entityId != null ? builder.entityId : "";
        this.actor = builder.actor != null ? builder.actor : "nexusflow-worker";
        this.severity = builder.severity != null ? builder.severity : Severity.INFO;
        this.details = builder.details != null ? builder.details : JsonValue.emptyObject();
    }

    public static Builder builder() {
        return new Builder();
    }

    public AuditEvent withSequenceId(long seqId) {
        return new Builder(this).sequenceId(seqId).build();
    }

    public long getSequenceId() {
        return sequenceId;
    }

    public String getEventId() {
        return eventId;
    }

    public Instant getTimestamp() {
        return timestamp;
    }

    public String getEventType() {
        return eventType;
    }

    public String getEntityType() {
        return entityType;
    }

    public String getEntityId() {
        return entityId;
    }

    public String getActor() {
        return actor;
    }

    public Severity getSeverity() {
        return severity;
    }

    public JsonValue getDetails() {
        return details;
    }

    public JsonValue toJson() {
        return JsonValue.objectBuilder()
                .put("sequenceId", sequenceId)
                .put("eventId", eventId)
                .put("timestamp", timestamp.toString())
                .put("eventType", eventType)
                .put("entityType", entityType)
                .put("entityId", entityId)
                .put("actor", actor)
                .put("severity", severity.name())
                .put("details", details)
                .build();
    }

    public static AuditEvent fromJson(JsonValue json) {
        if (json == null || !json.isObject()) {
            throw new IllegalArgumentException("AuditEvent JSON must be an object");
        }
        Builder builder = builder()
                .sequenceId(json.getLong("sequenceId", 0L))
                .eventId(json.getString("eventId", null))
                .eventType(json.requireString("eventType"))
                .entityType(json.getString("entityType", "SYSTEM"))
                .entityId(json.getString("entityId", ""))
                .actor(json.getString("actor", "nexusflow-worker"));

        if (json.has("timestamp") && json.get("timestamp").isString()) {
            builder.timestamp(Instant.parse(json.get("timestamp").asString()));
        }
        if (json.has("severity") && json.get("severity").isString()) {
            builder.severity(Severity.valueOf(json.get("severity").asString().toUpperCase()));
        }
        if (json.has("details")) {
            builder.details(json.get("details"));
        }
        return builder.build();
    }

    public static final class Builder {
        private long sequenceId;
        private String eventId;
        private Instant timestamp;
        private String eventType;
        private String entityType = "SYSTEM";
        private String entityId = "";
        private String actor = "nexusflow-worker";
        private Severity severity = Severity.INFO;
        private JsonValue details = JsonValue.emptyObject();

        private Builder() {
        }

        private Builder(AuditEvent src) {
            this.sequenceId = src.sequenceId;
            this.eventId = src.eventId;
            this.timestamp = src.timestamp;
            this.eventType = src.eventType;
            this.entityType = src.entityType;
            this.entityId = src.entityId;
            this.actor = src.actor;
            this.severity = src.severity;
            this.details = src.details;
        }

        public Builder sequenceId(long sequenceId) {
            this.sequenceId = sequenceId;
            return this;
        }

        public Builder eventId(String eventId) {
            this.eventId = eventId;
            return this;
        }

        public Builder timestamp(Instant timestamp) {
            this.timestamp = timestamp;
            return this;
        }

        public Builder eventType(String eventType) {
            this.eventType = eventType;
            return this;
        }

        public Builder entityType(String entityType) {
            this.entityType = entityType;
            return this;
        }

        public Builder entityId(String entityId) {
            this.entityId = entityId;
            return this;
        }

        public Builder actor(String actor) {
            this.actor = actor;
            return this;
        }

        public Builder severity(Severity severity) {
            this.severity = severity;
            return this;
        }

        public Builder details(JsonValue details) {
            this.details = details;
            return this;
        }

        public AuditEvent build() {
            return new AuditEvent(this);
        }
    }
}
