package dev.nexusflow.worker;

import dev.nexusflow.json.JsonValue;
import dev.nexusflow.model.AuditEvent;
import dev.nexusflow.model.DataBatch;
import dev.nexusflow.model.ExecutionResult;
import dev.nexusflow.model.TaskDefinition;
import dev.nexusflow.model.TaskStatus;
import dev.nexusflow.model.WorkflowSpec;
import dev.nexusflow.pipeline.PipelineRunner;
import dev.nexusflow.pipeline.PipelineStage;
import dev.nexusflow.store.InMemoryRepository;
import dev.nexusflow.store.SegmentedEventLog;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Objects;

/**
 * Executes individual {@link TaskDefinition} instances by dispatching them to
 * the local pipeline engine, the Rust compute bridge, or built-in handlers.
 */
public final class TaskExecutor {

    private final InMemoryRepository repository;
    private final SegmentedEventLog eventLog;
    private final RustBridgeClient rustBridgeClient;
    private final CheckpointManager checkpointManager;

    public TaskExecutor(
            InMemoryRepository repository,
            SegmentedEventLog eventLog,
            RustBridgeClient rustBridgeClient,
            CheckpointManager checkpointManager) {
        this.repository = Objects.requireNonNull(repository, "repository must not be null");
        this.eventLog = eventLog;
        this.rustBridgeClient = rustBridgeClient;
        this.checkpointManager = checkpointManager;
    }

    public ExecutionResult execute(TaskDefinition task, String workerId) {
        Instant startedAt = Instant.now();
        int attempt = task.getAttemptCount() + 1;
        TaskDefinition runningTask = task.withStatus(TaskStatus.RUNNING, workerId, attempt);
        repository.saveTask(runningTask);
        logEvent("TASK_STARTED", task.getId(), workerId, AuditEvent.Severity.INFO,
                JsonValue.objectBuilder().put("attempt", attempt).put("stageType", task.getStageType()).build());

        try {
            ExecutionResult result = dispatch(runningTask, workerId, startedAt);
            TaskStatus finalStatus = result.isSuccess() ? TaskStatus.COMPLETED : TaskStatus.FAILED;
            repository.saveTask(runningTask.withStatus(finalStatus, workerId, attempt));
            repository.saveResult(result);

            if (checkpointManager != null && result.isSuccess()) {
                checkpointManager.saveCheckpoint(task.getId(), task.getStageType(), result.getRecordsProcessed(), result.getOutput());
            }

            logEvent(
                    result.isSuccess() ? "TASK_COMPLETED" : "TASK_FAILED",
                    task.getId(),
                    workerId,
                    result.isSuccess() ? AuditEvent.Severity.INFO : AuditEvent.Severity.ERROR,
                    JsonValue.objectBuilder()
                            .put("durationMs", result.getDurationMs())
                            .put("recordsProcessed", result.getRecordsProcessed())
                            .build());
            return result;
        } catch (Exception ex) {
            Instant completedAt = Instant.now();
            long durationMs = Math.max(0L, Duration.between(startedAt, completedAt).toMillis());
            ExecutionResult failure = ExecutionResult.builder()
                    .taskId(task.getId())
                    .workflowId(task.getWorkflowId())
                    .workerId(workerId)
                    .success(false)
                    .status(TaskStatus.FAILED)
                    .errorMessage(ex.getMessage() != null ? ex.getMessage() : ex.getClass().getSimpleName())
                    .errorCode("EXECUTION_ERROR")
                    .durationMs(durationMs)
                    .startedAt(startedAt)
                    .completedAt(completedAt)
                    .build();

            repository.saveTask(runningTask.withStatus(TaskStatus.FAILED, workerId, attempt));
            repository.saveResult(failure);
            logEvent("TASK_FAILED", task.getId(), workerId, AuditEvent.Severity.ERROR,
                    JsonValue.objectBuilder().put("error", failure.getErrorMessage()).build());
            return failure;
        }
    }

    private ExecutionResult dispatch(TaskDefinition task, String workerId, Instant startedAt) throws Exception {
        String stageType = task.getStageType().trim().toUpperCase();
        return switch (stageType) {
            case "NOOP", "HEARTBEAT" -> buildSuccess(task, workerId, startedAt, JsonValue.objectBuilder()
                    .put("acknowledged", true)
                    .put("taskId", task.getId())
                    .build(), 0L);
            case "RUST_KERNEL" -> executeRustKernel(task, workerId, startedAt);
            case "PIPELINE" -> executePipeline(task, workerId, startedAt);
            default -> executeSingleStage(task, workerId, startedAt);
        };
    }

    private ExecutionResult executeRustKernel(TaskDefinition task, String workerId, Instant startedAt) throws Exception {
        if (rustBridgeClient == null) {
            throw new IllegalStateException("RustBridgeClient is not configured");
        }
        String kernel = task.getPayload().isObject()
                ? task.getPayload().getString("kernel", task.getName())
                : task.getName();
        RustBridgeClient.RustComputeResponse response = rustBridgeClient.executeKernel(kernel, task.getPayload());
        long records = task.getPayload().isObject() && task.getPayload().has("records")
                && task.getPayload().get("records").isArray()
                ? task.getPayload().get("records").size()
                : 1L;
        return buildSuccess(task, workerId, startedAt, response.body(), records);
    }

    private ExecutionResult executePipeline(TaskDefinition task, String workerId, Instant startedAt)
            throws PipelineStage.StageException {
        DataBatch batch = extractBatch(task);
        WorkflowSpec workflow = repository.findWorkflow(task.getWorkflowId()).orElse(null);
        PipelineRunner runner;
        if (workflow != null) {
            runner = PipelineRunner.fromWorkflow(workflow);
        } else if (task.getPayload().isObject() && task.getPayload().has("stages")
                && task.getPayload().get("stages").isArray()) {
            WorkflowSpec.Builder wb = WorkflowSpec.builder().name(task.getName());
            for (JsonValue s : task.getPayload().get("stages").asArray()) {
                wb.addStage(WorkflowSpec.StageSpec.fromJson(s));
            }
            runner = PipelineRunner.fromWorkflow(wb.build());
        } else {
            runner = new PipelineRunner(List.of());
        }
        PipelineRunner.PipelineReport report = runner.run(batch);
        return buildSuccess(task, workerId, startedAt, report.toJson(), report.outputBatch().size());
    }

    private ExecutionResult executeSingleStage(TaskDefinition task, String workerId, Instant startedAt)
            throws PipelineStage.StageException {
        DataBatch batch = extractBatch(task);
        JsonValue config = task.getPayload().isObject() && task.getPayload().has("config")
                ? task.getPayload().get("config")
                : task.getPayload();
        PipelineStage stage = PipelineRunner.instantiateStage(
                new WorkflowSpec.StageSpec(task.getName(), task.getStageType(), config, true));
        PipelineRunner runner = new PipelineRunner(List.of(stage));
        PipelineRunner.PipelineReport report = runner.run(batch);
        return buildSuccess(task, workerId, startedAt, report.toJson(), report.outputBatch().size());
    }

    private static DataBatch extractBatch(TaskDefinition task) {
        JsonValue payload = task.getPayload();
        if (payload.isObject() && payload.has("batch") && payload.get("batch").isObject()) {
            return DataBatch.fromJson(payload.get("batch"));
        }
        if (payload.isObject() && payload.has("records") && payload.get("records").isArray()) {
            return DataBatch.builder()
                    .workflowId(task.getWorkflowId())
                    .taskId(task.getId())
                    .records(payload.get("records").asArray())
                    .build();
        }
        return DataBatch.builder()
                .workflowId(task.getWorkflowId())
                .taskId(task.getId())
                .build();
    }

    private static ExecutionResult buildSuccess(
            TaskDefinition task,
            String workerId,
            Instant startedAt,
            JsonValue output,
            long recordsProcessed) {
        Instant completedAt = Instant.now();
        long durationMs = Math.max(0L, Duration.between(startedAt, completedAt).toMillis());
        return ExecutionResult.builder()
                .taskId(task.getId())
                .workflowId(task.getWorkflowId())
                .workerId(workerId)
                .success(true)
                .status(TaskStatus.COMPLETED)
                .output(output)
                .durationMs(durationMs)
                .recordsProcessed(recordsProcessed)
                .startedAt(startedAt)
                .completedAt(completedAt)
                .build();
    }

    private void logEvent(String type, String entityId, String actor, AuditEvent.Severity severity, JsonValue details) {
        if (eventLog == null) {
            return;
        }
        try {
            eventLog.append(AuditEvent.builder()
                    .eventType(type)
                    .entityType("TASK")
                    .entityId(entityId)
                    .actor(actor)
                    .severity(severity)
                    .details(details)
                    .build());
        } catch (Exception ignored) {
            // Audit logging failure should not crash task execution
        }
    }
}
