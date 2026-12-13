package dev.nexusflow.scheduler;

import dev.nexusflow.model.TaskDefinition;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.PriorityQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Thread-safe, bounded priority task queue with deduplication by task ID
 * and FIFO tie-breaking for tasks of equal priority.
 */
public final class PriorityTaskQueue {

    private static final class QueuedEntry {
        final TaskDefinition task;
        final long sequence;
        final long enqueuedAtNanos;

        QueuedEntry(TaskDefinition task, long sequence) {
            this.task = task;
            this.sequence = sequence;
            this.enqueuedAtNanos = System.nanoTime();
        }

        double effectivePriority(long nowNanos, long agingIntervalNanos) {
            if (agingIntervalNanos <= 0) {
                return task.getPriority();
            }
            long waitNanos = Math.max(0L, nowNanos - enqueuedAtNanos);
            double boost = (double) waitNanos / agingIntervalNanos;
            return task.getPriority() + Math.min(boost, 5.0);
        }
    }

    private final int capacity;
    private final long agingIntervalNanos;
    private final AtomicLong sequenceGenerator = new AtomicLong(0);
    private final ReentrantLock lock = new ReentrantLock();
    private final Condition notEmpty = lock.newCondition();
    private final Condition notFull = lock.newCondition();
    private final Map<String, QueuedEntry> indexById = new HashMap<>();
    private final PriorityQueue<QueuedEntry> heap;

    public PriorityTaskQueue(int capacity) {
        this(capacity, 0L);
    }

    public PriorityTaskQueue(int capacity, long agingIntervalMs) {
        if (capacity <= 0) {
            throw new IllegalArgumentException("Queue capacity must be positive: " + capacity);
        }
        this.capacity = capacity;
        this.agingIntervalNanos = agingIntervalMs > 0 ? TimeUnit.MILLISECONDS.toNanos(agingIntervalMs) : 0L;
        Comparator<QueuedEntry> comparator = (a, b) -> {
            long now = System.nanoTime();
            int cmp = Double.compare(
                    b.effectivePriority(now, agingIntervalNanos),
                    a.effectivePriority(now, agingIntervalNanos));
            if (cmp != 0) {
                return cmp;
            }
            return Long.compare(a.sequence, b.sequence);
        };
        this.heap = new PriorityQueue<>(Math.min(capacity, 1024), comparator);
    }

    /**
     * Attempts to enqueue a task without blocking. Returns false if full or duplicate.
     */
    public boolean offer(TaskDefinition task) {
        Objects.requireNonNull(task, "task must not be null");
        lock.lock();
        try {
            if (indexById.containsKey(task.getId()) || heap.size() >= capacity) {
                return false;
            }
            QueuedEntry entry = new QueuedEntry(task, sequenceGenerator.incrementAndGet());
            heap.offer(entry);
            indexById.put(task.getId(), entry);
            notEmpty.signal();
            return true;
        } finally {
            lock.unlock();
        }
    }

    /**
     * Enqueues a task, waiting up to the specified timeout if the queue is full.
     */
    public boolean offer(TaskDefinition task, long timeout, TimeUnit unit) throws InterruptedException {
        Objects.requireNonNull(task, "task must not be null");
        long nanos = unit.toNanos(timeout);
        lock.lockInterruptibly();
        try {
            if (indexById.containsKey(task.getId())) {
                return false;
            }
            while (heap.size() >= capacity) {
                if (nanos <= 0L) {
                    return false;
                }
                nanos = notFull.awaitNanos(nanos);
            }
            if (indexById.containsKey(task.getId())) {
                return false;
            }
            QueuedEntry entry = new QueuedEntry(task, sequenceGenerator.incrementAndGet());
            heap.offer(entry);
            indexById.put(task.getId(), entry);
            notEmpty.signal();
            return true;
        } finally {
            lock.unlock();
        }
    }

    /**
     * Retrieves and removes the highest-priority task, or returns null if empty.
     */
    public TaskDefinition poll() {
        lock.lock();
        try {
            QueuedEntry entry = heap.poll();
            if (entry == null) {
                return null;
            }
            indexById.remove(entry.task.getId());
            notFull.signal();
            return entry.task;
        } finally {
            lock.unlock();
        }
    }

    /**
     * Retrieves and removes the highest-priority task, waiting up to the given timeout.
     */
    public TaskDefinition poll(long timeout, TimeUnit unit) throws InterruptedException {
        long nanos = unit.toNanos(timeout);
        lock.lockInterruptibly();
        try {
            while (heap.isEmpty()) {
                if (nanos <= 0L) {
                    return null;
                }
                nanos = notEmpty.awaitNanos(nanos);
            }
            QueuedEntry entry = heap.poll();
            indexById.remove(entry.task.getId());
            notFull.signal();
            return entry.task;
        } finally {
            lock.unlock();
        }
    }

    public TaskDefinition peek() {
        lock.lock();
        try {
            QueuedEntry entry = heap.peek();
            return entry != null ? entry.task : null;
        } finally {
            lock.unlock();
        }
    }

    public boolean remove(String taskId) {
        if (taskId == null) {
            return false;
        }
        lock.lock();
        try {
            QueuedEntry entry = indexById.remove(taskId);
            if (entry == null) {
                return false;
            }
            heap.remove(entry);
            notFull.signal();
            return true;
        } finally {
            lock.unlock();
        }
    }

    public boolean contains(String taskId) {
        lock.lock();
        try {
            return indexById.containsKey(taskId);
        } finally {
            lock.unlock();
        }
    }

    public int size() {
        lock.lock();
        try {
            return heap.size();
        } finally {
            lock.unlock();
        }
    }

    public boolean isEmpty() {
        return size() == 0;
    }

    public int remainingCapacity() {
        lock.lock();
        try {
            return capacity - heap.size();
        } finally {
            lock.unlock();
        }
    }

    public List<TaskDefinition> drainTo(int maxElements) {
        lock.lock();
        try {
            int count = Math.min(maxElements, heap.size());
            List<TaskDefinition> drained = new ArrayList<>(count);
            for (int i = 0; i < count; i++) {
                QueuedEntry entry = heap.poll();
                if (entry != null) {
                    indexById.remove(entry.task.getId());
                    drained.add(entry.task);
                }
            }
            if (!drained.isEmpty()) {
                notFull.signalAll();
            }
            return drained;
        } finally {
            lock.unlock();
        }
    }

    public List<TaskDefinition> snapshot() {
        lock.lock();
        try {
            List<QueuedEntry> sorted = new ArrayList<>(heap);
            sorted.sort(heap.comparator());
            List<TaskDefinition> result = new ArrayList<>(sorted.size());
            for (QueuedEntry e : sorted) {
                result.add(e.task);
            }
            return result;
        } finally {
            lock.unlock();
        }
    }

    public void clear() {
        lock.lock();
        try {
            heap.clear();
            indexById.clear();
            notFull.signalAll();
        } finally {
            lock.unlock();
        }
    }
}
