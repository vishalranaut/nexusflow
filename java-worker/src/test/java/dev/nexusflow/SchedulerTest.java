package dev.nexusflow;

import dev.nexusflow.model.TaskDefinition;
import dev.nexusflow.scheduler.ConsistentHashRouter;
import dev.nexusflow.scheduler.PriorityTaskQueue;
import dev.nexusflow.scheduler.RetryPolicy;
import dev.nexusflow.scheduler.TokenBucketRateLimiter;

import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static dev.nexusflow.TestRunner.assertEquals;
import static dev.nexusflow.TestRunner.assertFalse;
import static dev.nexusflow.TestRunner.assertThrows;
import static dev.nexusflow.TestRunner.assertTrue;

/**
 * Unit tests for scheduler components: {@link PriorityTaskQueue}, {@link ConsistentHashRouter},
 * {@link TokenBucketRateLimiter}, and {@link RetryPolicy}.
 */
public final class SchedulerTest {

    private SchedulerTest() {
    }

    public static void register(TestRunner runner) {
        runner.add("SchedulerTest", "priorityQueueOrderingAndDedup", SchedulerTest::priorityQueueOrderingAndDedup);
        runner.add("SchedulerTest", "consistentHashRoutingAndReplicas", SchedulerTest::consistentHashRoutingAndReplicas);
        runner.add("SchedulerTest", "tokenBucketRateLimiter", SchedulerTest::tokenBucketRateLimiter);
        runner.add("SchedulerTest", "retryPolicyExecution", SchedulerTest::retryPolicyExecution);
    }

    private static void priorityQueueOrderingAndDedup() {
        PriorityTaskQueue queue = new PriorityTaskQueue(10);
        TaskDefinition low = TaskDefinition.builder().id("t-low").name("low").priority(2).build();
        TaskDefinition high = TaskDefinition.builder().id("t-high").name("high").priority(9).build();
        TaskDefinition mid = TaskDefinition.builder().id("t-mid").name("mid").priority(5).build();

        assertTrue(queue.offer(low));
        assertTrue(queue.offer(high));
        assertTrue(queue.offer(mid));
        assertFalse(queue.offer(high)); // duplicate ID rejected
        assertEquals(3, queue.size());

        assertEquals("t-high", queue.poll().getId());
        assertEquals("t-mid", queue.poll().getId());
        assertEquals("t-low", queue.poll().getId());
        assertTrue(queue.isEmpty());
    }

    private static void consistentHashRoutingAndReplicas() {
        ConsistentHashRouter router = new ConsistentHashRouter(64);
        assertTrue(router.route("key-1").isEmpty());

        router.addNode("worker-1");
        router.addNode("worker-2");
        router.addNode("worker-3");

        String first = router.route("partition-alpha").orElseThrow();
        String second = router.route("partition-alpha").orElseThrow();
        assertEquals(first, second);

        List<String> replicas = router.routeN("partition-alpha", 2);
        assertEquals(2, replicas.size());
        assertTrue(!replicas.get(0).equals(replicas.get(1)));

        router.removeNode("worker-2");
        assertEquals(2, router.nodeCount());
        assertTrue(router.route("partition-alpha").isPresent());
    }

    private static void tokenBucketRateLimiter() throws InterruptedException {
        TokenBucketRateLimiter limiter = new TokenBucketRateLimiter(3.0, 20.0);
        assertTrue(limiter.tryAcquire());
        assertTrue(limiter.tryAcquire());
        assertTrue(limiter.tryAcquire());
        assertFalse(limiter.tryAcquire());

        Thread.sleep(120);
        assertTrue(limiter.tryAcquire());
    }

    private static void retryPolicyExecution() throws Exception {
        RetryPolicy policy = RetryPolicy.fixed(3, 5L);
        AtomicInteger attempts = new AtomicInteger(0);
        String result = policy.execute(() -> {
            if (attempts.incrementAndGet() < 3) {
                throw new IllegalStateException("transient");
            }
            return "ok";
        });
        assertEquals("ok", result);
        assertEquals(3, attempts.get());

        RetryPolicy failPolicy = RetryPolicy.fixed(2, 1L);
        assertThrows(IllegalStateException.class, () -> failPolicy.execute(() -> {
            throw new IllegalStateException("permanent");
        }));
    }
}
