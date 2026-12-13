package dev.nexusflow.model;

import dev.nexusflow.json.JsonValue;

import java.time.Instant;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.Objects;
import java.util.Set;

/**
 * Represents a registered worker node in the NexusFlow execution cluster.
 */
public final class WorkerNode {

    public enum Status {
        IDLE,
        BUSY,
        DRAINING,
        OFFLINE
    }

    private final String workerId;
    private final String host;
    private final int port;
    private final Set<String> capabilities;
    private final Status status;
    private final int activeTasks;
    private final int maxConcurrency;
    private final long completedTasks;
    private final long failedTasks;
    private final Instant lastHeartbeat;
    private final double cpuLoad;
    private final long memoryUsedBytes;

    private WorkerNode(Builder builder) {
        this.workerId = Objects.requireNonNull(builder.workerId, "workerId must not be null");
        this.host = builder.host != null ? builder.host : "localhost";
        this.port = builder.port;
        this.capabilities = Collections.unmodifiableSet(new LinkedHashSet<>(builder.capabilities));
        this.status = builder.status != null ? builder.status : Status.IDLE;
        this.activeTasks = Math.max(0, builder.activeTasks);
        this.maxConcurrency = Math.max(1, builder.maxConcurrency);
        this.completedTasks = Math.max(0L, builder.completedTasks);
        this.failedTasks = Math.max(0L, builder.failedTasks);
        this.lastHeartbeat = builder.lastHeartbeat != null ? builder.lastHeartbeat : Instant.now();
        this.cpuLoad = builder.cpuLoad;
        this.memoryUsedBytes = Math.max(0L, builder.memoryUsedBytes);
    }

    public static Builder builder() {
        return new Builder();
    }

    public Builder toBuilder() {
        return new Builder(this);
    }

    public String getWorkerId() {
        return workerId;
    }

    public String getHost() {
        return host;
    }

    public int getPort() {
        return port;
    }

    public Set<String> getCapabilities() {
        return capabilities;
    }

    public Status getStatus() {
        return status;
    }

    public int getActiveTasks() {
        return activeTasks;
    }

    public int getMaxConcurrency() {
        return maxConcurrency;
    }

    public long getCompletedTasks() {
        return completedTasks;
    }

    public long getFailedTasks() {
        return failedTasks;
    }

    public Instant getLastHeartbeat() {
        return lastHeartbeat;
    }

    public double getCpuLoad() {
        return cpuLoad;
    }

    public long getMemoryUsedBytes() {
        return memoryUsedBytes;
    }

    public boolean isAvailable() {
        return (status == Status.IDLE || status == Status.BUSY) && activeTasks < maxConcurrency;
    }

    public JsonValue toJson() {
        JsonValue.ArrayBuilder capArr = JsonValue.arrayBuilder();
        for (String cap : capabilities) {
            capArr.add(cap);
        }
        return JsonValue.objectBuilder()
                .put("workerId", workerId)
                .put("host", host)
                .put("port", port)
                .put("capabilities", capArr.build())
                .put("status", status.name())
                .put("activeTasks", activeTasks)
                .put("maxConcurrency", maxConcurrency)
                .put("completedTasks", completedTasks)
                .put("failedTasks", failedTasks)
                .put("lastHeartbeat", lastHeartbeat.toString())
                .put("cpuLoad", cpuLoad)
                .put("memoryUsedBytes", memoryUsedBytes)
                .build();
    }

    public static WorkerNode fromJson(JsonValue json) {
        if (json == null || !json.isObject()) {
            throw new IllegalArgumentException("WorkerNode JSON must be an object");
        }
        Builder builder = builder()
                .workerId(json.requireString("workerId"))
                .host(json.getString("host", "localhost"))
                .port(json.getInt("port", 8080))
                .activeTasks(json.getInt("activeTasks", 0))
                .maxConcurrency(json.getInt("maxConcurrency", 4))
                .completedTasks(json.getLong("completedTasks", 0L))
                .failedTasks(json.getLong("failedTasks", 0L))
                .cpuLoad(json.getDouble("cpuLoad", 0.0))
                .memoryUsedBytes(json.getLong("memoryUsedBytes", 0L));

        if (json.has("status") && json.get("status").isString()) {
            builder.status(Status.valueOf(json.get("status").asString().toUpperCase()));
        }
        if (json.has("capabilities")) {
            for (String cap : json.getStringList("capabilities")) {
                builder.addCapability(cap);
            }
        }
        if (json.has("lastHeartbeat") && json.get("lastHeartbeat").isString()) {
            builder.lastHeartbeat(Instant.parse(json.get("lastHeartbeat").asString()));
        }
        return builder.build();
    }

    public static final class Builder {
        private String workerId;
        private String host = "localhost";
        private int port = 8080;
        private final Set<String> capabilities = new LinkedHashSet<>();
        private Status status = Status.IDLE;
        private int activeTasks = 0;
        private int maxConcurrency = 4;
        private long completedTasks = 0L;
        private long failedTasks = 0L;
        private Instant lastHeartbeat;
        private double cpuLoad = 0.0;
        private long memoryUsedBytes = 0L;

        private Builder() {
        }

        private Builder(WorkerNode src) {
            this.workerId = src.workerId;
            this.host = src.host;
            this.port = src.port;
            this.capabilities.addAll(src.capabilities);
            this.status = src.status;
            this.activeTasks = src.activeTasks;
            this.maxConcurrency = src.maxConcurrency;
            this.completedTasks = src.completedTasks;
            this.failedTasks = src.failedTasks;
            this.lastHeartbeat = src.lastHeartbeat;
            this.cpuLoad = src.cpuLoad;
            this.memoryUsedBytes = src.memoryUsedBytes;
        }

        public Builder workerId(String workerId) {
            this.workerId = workerId;
            return this;
        }

        public Builder host(String host) {
            this.host = host;
            return this;
        }

        public Builder port(int port) {
            this.port = port;
            return this;
        }

        public Builder addCapability(String capability) {
            if (capability != null && !capability.isBlank()) {
                this.capabilities.add(capability);
            }
            return this;
        }

        public Builder capabilities(Set<String> capabilities) {
            this.capabilities.clear();
            if (capabilities != null) {
                this.capabilities.addAll(capabilities);
            }
            return this;
        }

        public Builder status(Status status) {
            this.status = status;
            return this;
        }

        public Builder activeTasks(int activeTasks) {
            this.activeTasks = activeTasks;
            return this;
        }

        public Builder maxConcurrency(int maxConcurrency) {
            this.maxConcurrency = maxConcurrency;
            return this;
        }

        public Builder completedTasks(long completedTasks) {
            this.completedTasks = completedTasks;
            return this;
        }

        public Builder failedTasks(long failedTasks) {
            this.failedTasks = failedTasks;
            return this;
        }

        public Builder lastHeartbeat(Instant lastHeartbeat) {
            this.lastHeartbeat = lastHeartbeat;
            return this;
        }

        public Builder cpuLoad(double cpuLoad) {
            this.cpuLoad = cpuLoad;
            return this;
        }

        public Builder memoryUsedBytes(long memoryUsedBytes) {
            this.memoryUsedBytes = memoryUsedBytes;
            return this;
        }

        public WorkerNode build() {
            return new WorkerNode(this);
        }
    }
}
