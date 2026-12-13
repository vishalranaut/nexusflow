package dev.nexusflow.worker;

import dev.nexusflow.json.JsonParser;
import dev.nexusflow.json.JsonValue;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Stream;

/**
 * Manages durable task and pipeline checkpoints with atomic file writes
 * and fast in-memory caching.
 */
public final class CheckpointManager {

    public record Checkpoint(
            String taskId,
            String stageName,
            long offset,
            JsonValue state,
            Instant updatedAt) {

        public JsonValue toJson() {
            return JsonValue.objectBuilder()
                    .put("taskId", taskId)
                    .put("stageName", stageName)
                    .put("offset", offset)
                    .put("state", state != null ? state : JsonValue.emptyObject())
                    .put("updatedAt", updatedAt.toString())
                    .build();
        }

        public static Checkpoint fromJson(JsonValue json) {
            return new Checkpoint(
                    json.requireString("taskId"),
                    json.getString("stageName", "init"),
                    json.getLong("offset", 0L),
                    json.has("state") ? json.get("state") : JsonValue.emptyObject(),
                    json.has("updatedAt") && json.get("updatedAt").isString()
                            ? Instant.parse(json.get("updatedAt").asString())
                            : Instant.now());
        }
    }

    private final Path checkpointDir;
    private final Map<String, Checkpoint> memoryCache = new ConcurrentHashMap<>();

    public CheckpointManager(Path checkpointDir) throws IOException {
        this.checkpointDir = Objects.requireNonNull(checkpointDir, "checkpointDir must not be null");
        Files.createDirectories(checkpointDir);
    }

    public Checkpoint saveCheckpoint(String taskId, String stageName, long offset, JsonValue state) throws IOException {
        Objects.requireNonNull(taskId, "taskId must not be null");
        Checkpoint cp = new Checkpoint(
                taskId,
                stageName != null ? stageName : "init",
                offset,
                state != null ? state : JsonValue.emptyObject(),
                Instant.now());

        Path target = resolvePath(taskId);
        Path temp = checkpointDir.resolve(sanitize(taskId) + ".ckpt.tmp");
        Files.writeString(temp, cp.toJson().toPrettyJson(), StandardCharsets.UTF_8);
        try {
            Files.move(temp, target, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        } catch (AtomicMoveNotSupportedException e) {
            Files.move(temp, target, StandardCopyOption.REPLACE_EXISTING);
        }
        memoryCache.put(taskId, cp);
        return cp;
    }

    public Optional<Checkpoint> loadCheckpoint(String taskId) throws IOException {
        if (taskId == null || taskId.isBlank()) {
            return Optional.empty();
        }
        Checkpoint cached = memoryCache.get(taskId);
        if (cached != null) {
            return Optional.of(cached);
        }
        Path target = resolvePath(taskId);
        if (!Files.exists(target)) {
            return Optional.empty();
        }
        String content = Files.readString(target, StandardCharsets.UTF_8);
        Checkpoint loaded = Checkpoint.fromJson(JsonParser.parse(content));
        memoryCache.put(taskId, loaded);
        return Optional.of(loaded);
    }

    public boolean deleteCheckpoint(String taskId) throws IOException {
        if (taskId == null || taskId.isBlank()) {
            return false;
        }
        memoryCache.remove(taskId);
        return Files.deleteIfExists(resolvePath(taskId));
    }

    public List<String> listCheckpointIds() throws IOException {
        List<String> ids = new ArrayList<>();
        try (Stream<Path> stream = Files.list(checkpointDir)) {
            stream.filter(p -> p.getFileName().toString().endsWith(".ckpt"))
                    .forEach(p -> {
                        String name = p.getFileName().toString();
                        ids.add(name.substring(0, name.length() - ".ckpt".length()));
                    });
        }
        Collections.sort(ids);
        return Collections.unmodifiableList(ids);
    }

    private Path resolvePath(String taskId) {
        return checkpointDir.resolve(sanitize(taskId) + ".ckpt");
    }

    private static String sanitize(String taskId) {
        return taskId.replaceAll("[^a-zA-Z0-9._-]", "_");
    }
}
