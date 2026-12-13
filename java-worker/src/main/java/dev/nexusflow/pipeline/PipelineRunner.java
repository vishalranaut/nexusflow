package dev.nexusflow.pipeline;

import dev.nexusflow.json.JsonValue;
import dev.nexusflow.model.DataBatch;
import dev.nexusflow.model.WorkflowSpec;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * Executes an ordered sequence of {@link PipelineStage} instances against a {@link DataBatch},
 * collecting per-stage latency, record counts, and quarantined records.
 */
public final class PipelineRunner {

    public record StageReport(
            String stageName,
            String stageType,
            int inputRecords,
            int outputRecords,
            long durationMs) {

        public JsonValue toJson() {
            return JsonValue.objectBuilder()
                    .put("stageName", stageName)
                    .put("stageType", stageType)
                    .put("inputRecords", inputRecords)
                    .put("outputRecords", outputRecords)
                    .put("durationMs", durationMs)
                    .build();
        }
    }

    public record PipelineReport(
            String runId,
            String workflowId,
            DataBatch outputBatch,
            List<StageReport> stageReports,
            Map<String, Double> counters,
            List<JsonValue> quarantinedRecords,
            List<String> warnings,
            long totalDurationMs) {

        public JsonValue toJson() {
            JsonValue.ArrayBuilder stagesArr = JsonValue.arrayBuilder();
            for (StageReport sr : stageReports) {
                stagesArr.add(sr.toJson());
            }
            JsonValue.ObjectBuilder countersObj = JsonValue.objectBuilder();
            for (Map.Entry<String, Double> e : counters.entrySet()) {
                countersObj.put(e.getKey(), e.getValue());
            }
            JsonValue.ArrayBuilder warningsArr = JsonValue.arrayBuilder();
            for (String w : warnings) {
                warningsArr.add(w);
            }
            return JsonValue.objectBuilder()
                    .put("runId", runId)
                    .put("workflowId", workflowId)
                    .put("outputBatch", outputBatch.toJson())
                    .put("stageReports", stagesArr.build())
                    .put("counters", countersObj.build())
                    .put("quarantinedCount", quarantinedRecords.size())
                    .put("warnings", warningsArr.build())
                    .put("totalDurationMs", totalDurationMs)
                    .build();
        }
    }

    private final List<PipelineStage> stages;

    public PipelineRunner(List<PipelineStage> stages) {
        this.stages = stages != null ? List.copyOf(stages) : Collections.emptyList();
    }

    public static PipelineRunner fromWorkflow(WorkflowSpec spec) {
        spec.validate();
        List<PipelineStage> built = new ArrayList<>();
        for (WorkflowSpec.StageSpec stageSpec : spec.getStages()) {
            if (!stageSpec.enabled()) {
                continue;
            }
            built.add(instantiateStage(stageSpec));
        }
        return new PipelineRunner(built);
    }

    public static PipelineStage instantiateStage(WorkflowSpec.StageSpec stageSpec) {
        String type = stageSpec.type().trim().toUpperCase();
        return switch (type) {
            case "VALIDATION" -> ValidationStage.fromConfig(stageSpec.name(), stageSpec.config());
            case "TRANSFORM" -> TransformStage.fromConfig(stageSpec.name(), stageSpec.config());
            case "ENRICHMENT" -> EnrichmentStage.fromConfig(stageSpec.name(), stageSpec.config());
            case "AGGREGATION" -> AggregationStage.fromConfig(stageSpec.name(), stageSpec.config());
            default -> throw new IllegalArgumentException("Unsupported pipeline stage type: " + stageSpec.type());
        };
    }

    public PipelineReport run(DataBatch initialBatch) throws PipelineStage.StageException {
        String runId = UUID.randomUUID().toString();
        PipelineStage.StageContext context = new PipelineStage.StageContext(runId, initialBatch.getWorkflowId());
        Instant runStart = Instant.now();

        DataBatch current = initialBatch;
        List<StageReport> reports = new ArrayList<>(stages.size());
        for (PipelineStage stage : stages) {
            int inCount = current.size();
            Instant stageStart = Instant.now();
            current = stage.process(current, context);
            long elapsedMs = Math.max(0L, Duration.between(stageStart, Instant.now()).toMillis());
            reports.add(new StageReport(stage.name(), stage.stageType(), inCount, current.size(), elapsedMs));
        }

        long totalMs = Math.max(0L, Duration.between(runStart, Instant.now()).toMillis());
        return new PipelineReport(
                runId,
                initialBatch.getWorkflowId(),
                current,
                Collections.unmodifiableList(reports),
                new LinkedHashMap<>(context.getCounters()),
                context.getQuarantinedRecords(),
                context.getWarnings(),
                totalMs);
    }

    public List<PipelineStage> getStages() {
        return stages;
    }
}
