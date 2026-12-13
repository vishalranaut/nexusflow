package dev.nexusflow.worker;

import dev.nexusflow.json.JsonValue;
import dev.nexusflow.model.ExecutionResult;
import dev.nexusflow.model.TaskDefinition;
import dev.nexusflow.model.TaskStatus;
import dev.nexusflow.model.WorkerNode;
import dev.nexusflow.scheduler.ConsistentHashRouter;
import dev.nexusflow.scheduler.PriorityTaskQueue;
import dev.nexusflow.scheduler.RetryPolicy;
import dev.nexusflow.scheduler.TokenBucketRateLimiter;
import dev.nexusflow.store.InMemoryRepository;

import java.io.Closeable;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Multi-threaded worker pool consuming prioritized tasks from a {@link PriorityTaskQueue},
 * enforcing rate limits, routing partition keys via {@link ConsistentHashRouter}, and
 * retrying transient failures.
 */
public final class WorkerPool implements Closeable {

    private final int workerCount;
    private final PriorityTaskQueue queue;
    private final InMemoryRepository repository;
    private final TaskExecutor taskExecutor;
    private final ConsistentHashRouter router;
    private final TokenBucketRateLimiter rateLimiter;
    private final RetryPolicy retryPolicy;

    private final ExecutorService executorService;
    private final List<String> workerIds = new ArrayList<>();
    private final ConcurrentHashMap<String, CompletableFuture<ExecutionResult>> futuresByTaskId = new ConcurrentHashMap<>();
    private final AtomicBoolean running = new AtomicBoolean(false);
    private final AtomicInteger activeWorkers = new AtomicInteger(0);
    private final AtomicLong totalExecuted = new AtomicLong(0);
    private final AtomicLong totalFailed = new AtomicLong(0);

    public WorkerPool(
            int workerCount,
            int queueCapacity,
            InMemoryRepository repository,
            TaskExecutor taskExecutor,
            TokenBucketRateLimiter rateLimiter,
            RetryPolicy retryPolicy) {
        if (workerCount <= 0) {
            throw new IllegalArgumentException("workerCount must be positive");
        }
        this.workerCount = workerCount;
        this.queue = new PriorityTaskQueue(queueCapacity);
        this.repository = Objects.requireNonNull(repository, "repository must not be null");
        this.taskExecutor = Objects.requireNonNull(taskExecutor, "taskExecutor must not be null");
        this.router = new ConsistentHashRouter();
        this.rateLimiter = rateLimiter != null ? rateLimiter : new TokenBucketRateLimiter(1000.0, 500.0);
        this.retryPolicy = retryPolicy != null ? retryPolicy : RetryPolicy.noRetry();
        this.executorService = Executors.newFixedThreadPool(workerCount, r -> {
            Thread t = new Thread(r);
            t.setName("nexusflow-worker-" + t.getId());
            t.setDaemon(true);
            return t;
        });

        for (int i = 1; i <= workerCount; i++) {
            String wid = "worker-" + i;
            workerIds.add(wid);
            router.addNode(wid);
            repository.saveWorker(WorkerNode.builder()
                    .workerId(wid)
                    .host("localhost")
                    .status(WorkerNode.Status.IDLE)
                    .maxConcurrency(1)
                    .capabilities(Set.of("PIPELINE", "VALIDATION", "TRANSFORM", "ENRICHMENT", "AGGREGATION", "RUST_KERNEL"))
                    .build());
        }
    }

    public void start() {
        if (!running.compareAndSet(false, true)) {
            return;
        }
        for (String workerId : workerIds) {
            executorService.submit(() -> runWorkerLoop(workerId));
        }
    }

    public CompletableFuture<ExecutionResult> submit(TaskDefinition task) {
        Objects.requireNonNull(task, "task must not be null");
        if (!running.get()) {
            throw new IllegalStateException("WorkerPool is not running");
        }
        TaskDefinition queued = task.withStatus(TaskStatus.QUEUED, null, task.getAttemptCount());
        repository.saveTask(queued);
        CompletableFuture<ExecutionResult> future = new CompletableFuture<>();
        futuresByTaskId.put(queued.getId(), future);
        if (!queue.offer(queued)) {
            futuresByTaskId.remove(queued.getId());
            TaskDefinition rejected = queued.withStatus(TaskStatus.FAILED, null, queued.getAttemptCount());
            repository.saveTask(rejected);
            future.completeExceptionally(new IllegalStateException("Task queue is full or duplicate task ID"));
        }
        return future;
    }

    public boolean cancel(String taskId) {
        boolean removed = queue.remove(taskId);
        if (removed) {
            repository.findTask(taskId).ifPresent(t ->
                    repository.saveTask(t.withStatus(TaskStatus.CANCELLED, null, t.getAttemptCount())));
            CompletableFuture<ExecutionResult> future = futuresByTaskId.remove(taskId);
            if (future != null) {
                future.cancel(false);
            }
        }
        return removed;
    }

    private void runWorkerLoop(String workerId) {
        while (running.get() || !queue.isEmpty()) {
            try {
                TaskDefinition task = queue.poll(200, TimeUnit.MILLISECONDS);
                if (task == null) {
                    continue;
                }
                rateLimiter.acquire();
                activeWorkers.incrementAndGet();
                updateWorkerNode(workerId, WorkerNode.Status.BUSY, 1, 0L, 0L);

                ExecutionResult result = executeWithRetry(task, workerId);
                totalExecuted.incrementAndGet();
                if (!result.isSuccess()) {
                    totalFailed.incrementAndGet();
                }
                updateWorkerNode(
                        workerId,
                        WorkerNode.Status.IDLE,
                        0,
                        result.isSuccess() ? 1L : 0L,
                        result.isSuccess() ? 0L : 1L);

                CompletableFuture<ExecutionResult> future = futuresByTaskId.remove(task.getId());
                if (future != null) {
                    future.complete(result);
                }
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
                break;
            } catch (Exception ex) {
                // Keep worker thread alive on unexpected loop errors
            } finally {
                if (activeWorkers.get() > 0) {
                    activeWorkers.decrementAndGet();
                }
            }
        }
        updateWorkerNode(workerId, WorkerNode.Status.OFFLINE, 0, 0L, 0L);
    }

    private ExecutionResult executeWithRetry(TaskDefinition task, String workerId) {
        int maxAttempts = Math.min(retryPolicy.getMaxAttempts(), task.getMaxRetries() + 1);
        TaskDefinition current = task;
        ExecutionResult lastResult = null;
        for (int attempt = 1; attempt <= maxAttempts; attempt++) {
            lastResult = taskExecutor.execute(current, workerId);
            if (lastResult.isSuccess() || attempt >= maxAttempts) {
                return lastResult;
            }
            current = current.withStatus(TaskStatus.RETRYING, workerId, attempt);
            repository.saveTask(current);
            long delayMs = retryPolicy.computeDelayMs(attempt);
            if (delayMs > 0L) {
                try {
                    Thread.sleep(delayMs);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return lastResult;
                }
            }
        }
        return lastResult;
    }

    private void updateWorkerNode(
            String workerId,
            WorkerNode.Status status,
            int activeTasks,
            long completedDelta,
            long failedDelta) {
        repository.findWorker(workerId).ifPresent(existing -> repository.saveWorker(
                existing.toBuilder()
                        .status(status)
                        .activeTasks(activeTasks)
                        .completedTasks(existing.getCompletedTasks() + completedDelta)
                        .failedTasks(existing.getFailedTasks() + failedDelta)
                        .lastHeartbeat(Instant.now())
                        .build()));
    }

    public JsonValue getPoolMetrics() {
        return JsonValue.objectBuilder()
                .put("workerCount", workerCount)
                .put("activeWorkers", activeWorkers.get())
                .put("queueDepth", queue.size())
                .put("queueRemainingCapacity", queue.remainingCapacity())
                .put("totalExecuted", totalExecuted.get())
                .put("totalFailed", totalFailed.get())
                .put("running", running.get())
                .put("availableRateTokens", rateLimiter.availableTokens())
                .build();
    }

    public ConsistentHashRouter getRouter() {
        return router;
    }

    public int getQueueSize() {
        return queue.size();
    }

    public boolean isRunning() {
        return running.get();
    }

    @Override
    public void close() {
        running.set(false);
        executorService.shutdown();
        try {
            if (!executorService.awaitTermination(5, TimeUnit.SECONDS)) {
                executorService.shutdownNow();
            }
        } catch (InterruptedException e) {
            executorService.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }
}
