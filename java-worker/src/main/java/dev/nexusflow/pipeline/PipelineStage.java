package dev.nexusflow.pipeline;

import dev.nexusflow.json.JsonValue;
import dev.nexusflow.model.DataBatch;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Contract for a composable data transformation stage in a NexusFlow pipeline.
 */
public interface PipelineStage {

    String name();

    String stageType();

    DataBatch process(DataBatch input, StageContext context) throws StageException;

    default void validateConfig(JsonValue config) throws StageException {
        // Optional override for stage-specific configuration checks
    }

    /**
     * Mutable execution context shared across stages in a single pipeline run.
     */
    final class StageContext {
        private final String runId;
        private final String workflowId;
        private final Map<String, Double> counters = new LinkedHashMap<>();
        private final List<JsonValue> quarantinedRecords = new ArrayList<>();
        private final List<String> warnings = new ArrayList<>();
        private final Map<String, Object> attributes = new LinkedHashMap<>();

        public StageContext(String runId, String workflowId) {
            this.runId = runId;
            this.workflowId = workflowId;
        }

        public String getRunId() {
            return runId;
        }

        public String getWorkflowId() {
            return workflowId;
        }

        public synchronized void incrementCounter(String name, double delta) {
            counters.merge(name, delta, Double::sum);
        }

        public synchronized void addQuarantined(JsonValue record, String reason) {
            JsonValue wrapped = JsonValue.objectBuilder()
                    .put("reason", reason)
                    .put("record", record)
                    .build();
            quarantinedRecords.add(wrapped);
            incrementCounter("records.quarantined", 1.0);
        }

        public synchronized void addWarning(String warning) {
            warnings.add(warning);
        }

        public synchronized void setAttribute(String key, Object value) {
            attributes.put(key, value);
        }

        public synchronized Object getAttribute(String key) {
            return attributes.get(key);
        }

        public synchronized Map<String, Double> getCounters() {
            return Collections.unmodifiableMap(new LinkedHashMap<>(counters));
        }

        public synchronized List<JsonValue> getQuarantinedRecords() {
            return Collections.unmodifiableList(new ArrayList<>(quarantinedRecords));
        }

        public synchronized List<String> getWarnings() {
            return Collections.unmodifiableList(new ArrayList<>(warnings));
        }
    }

    /**
     * Exception raised when a pipeline stage fails unrecoverably.
     */
    final class StageException extends Exception {
        private final String stageName;

        public StageException(String stageName, String message) {
            super("[" + stageName + "] " + message);
            this.stageName = stageName;
        }

        public StageException(String stageName, String message, Throwable cause) {
            super("[" + stageName + "] " + message, cause);
            this.stageName = stageName;
        }

        public String getStageName() {
            return stageName;
        }
    }
}
