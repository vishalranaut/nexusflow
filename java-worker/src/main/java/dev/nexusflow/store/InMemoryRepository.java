package dev.nexusflow.store;

import dev.nexusflow.json.JsonValue;
import dev.nexusflow.model.ExecutionResult;
import dev.nexusflow.model.TaskDefinition;
import dev.nexusflow.model.TaskStatus;
import dev.nexusflow.model.WorkerNode;
import dev.nexusflow.model.WorkflowSpec;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Thread-safe in-memory repository for workflows, tasks, workers, and execution results.
 */
public final class InMemoryRepository {

    private final Map<String, WorkflowSpec> workflows = new ConcurrentHashMap<>();
    private final Map<String, TaskDefinition> tasks = new ConcurrentHashMap<>();
    private final Map<String, WorkerNode> workers = new ConcurrentHashMap<>();
    private final Map<String, ExecutionResult> results = new ConcurrentHashMap<>();

    // --- Workflows ---

    public WorkflowSpec saveWorkflow(WorkflowSpec spec) {
        Objects.requireNonNull(spec, "spec must not be null");
        spec.validate();
        workflows.put(spec.getId(), spec);
        return spec;
    }

    public Optional<WorkflowSpec> findWorkflow(String id) {
        return id == null ? Optional.empty() : Optional.ofNullable(workflows.get(id));
    }

    public List<WorkflowSpec> listWorkflows() {
        List<WorkflowSpec> list = new ArrayList<>(workflows.values());
        list.sort(Comparator.comparing(WorkflowSpec::getCreatedAt).reversed());
        return Collections.unmodifiableList(list);
    }

    public boolean deleteWorkflow(String id) {
        return id != null && workflows.remove(id) != null;
    }

    // --- Tasks ---

    public TaskDefinition saveTask(TaskDefinition task) {
        Objects.requireNonNull(task, "task must not be null");
        tasks.put(task.getId(), task);
        return task;
    }

    public Optional<TaskDefinition> findTask(String id) {
        return id == null ? Optional.empty() : Optional.ofNullable(tasks.get(id));
    }

    public List<TaskDefinition> listTasks(TaskStatus statusFilter, String workflowIdFilter, int offset, int limit) {
        List<TaskDefinition> filtered = new ArrayList<>();
        for (TaskDefinition task : tasks.values()) {
            if (statusFilter != null && task.getStatus() != statusFilter) {
                continue;
            }
            if (workflowIdFilter != null && !workflowIdFilter.isBlank()
                    && !workflowIdFilter.equals(task.getWorkflowId())) {
                continue;
            }
            filtered.add(task);
        }
        filtered.sort(Comparator.comparing(TaskDefinition::getCreatedAt).reversed());
        int from = Math.max(0, Math.min(offset, filtered.size()));
        int to = limit <= 0 ? filtered.size() : Math.min(filtered.size(), from + limit);
        return Collections.unmodifiableList(filtered.subList(from, to));
    }

    public boolean deleteTask(String id) {
        return id != null && tasks.remove(id) != null;
    }

    // --- Workers ---

    public WorkerNode saveWorker(WorkerNode node) {
        Objects.requireNonNull(node, "node must not be null");
        workers.put(node.getWorkerId(), node);
        return node;
    }

    public Optional<WorkerNode> findWorker(String workerId) {
        return workerId == null ? Optional.empty() : Optional.ofNullable(workers.get(workerId));
    }

    public List<WorkerNode> listWorkers() {
        List<WorkerNode> list = new ArrayList<>(workers.values());
        list.sort(Comparator.comparing(WorkerNode::getWorkerId));
        return Collections.unmodifiableList(list);
    }

    public boolean deleteWorker(String workerId) {
        return workerId != null && workers.remove(workerId) != null;
    }

    // --- Results ---

    public ExecutionResult saveResult(ExecutionResult result) {
        Objects.requireNonNull(result, "result must not be null");
        results.put(result.getTaskId(), result);
        return result;
    }

    public Optional<ExecutionResult> findResult(String taskId) {
        return taskId == null ? Optional.empty() : Optional.ofNullable(results.get(taskId));
    }

    public List<ExecutionResult> listResults() {
        return Collections.unmodifiableList(new ArrayList<>(results.values()));
    }

    // --- Summary metrics ---

    public JsonValue summaryMetrics() {
        long pending = 0;
        long queued = 0;
        long running = 0;
        long completed = 0;
        long failed = 0;
        for (TaskDefinition t : tasks.values()) {
            switch (t.getStatus()) {
                case PENDING -> pending++;
                case QUEUED, RETRYING -> queued++;
                case RUNNING -> running++;
                case COMPLETED -> completed++;
                case FAILED, DEAD_LETTER, CANCELLED -> failed++;
            }
        }
        return JsonValue.objectBuilder()
                .put("workflowsCount", workflows.size())
                .put("tasksTotal", tasks.size())
                .put("tasksPending", pending)
                .put("tasksQueued", queued)
                .put("tasksRunning", running)
                .put("tasksCompleted", completed)
                .put("tasksFailed", failed)
                .put("workersCount", workers.size())
                .put("resultsCount", results.size())
                .build();
    }
}
