package dev.nexusflow;

import dev.nexusflow.json.JsonValue;
import dev.nexusflow.model.AuditEvent;
import dev.nexusflow.model.TaskDefinition;
import dev.nexusflow.model.TaskStatus;
import dev.nexusflow.model.WorkflowSpec;
import dev.nexusflow.store.InMemoryRepository;
import dev.nexusflow.store.SegmentedEventLog;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static dev.nexusflow.TestRunner.assertEquals;
import static dev.nexusflow.TestRunner.assertTrue;

/**
 * Unit tests for {@link InMemoryRepository} and {@link SegmentedEventLog}.
 */
public final class StoreTest {

    private StoreTest() {
    }

    public static void register(TestRunner runner) {
        runner.add("StoreTest", "repositoryCrudAndFiltering", StoreTest::repositoryCrudAndFiltering);
        runner.add("StoreTest", "segmentedEventLogRotationAndIntegrity", StoreTest::segmentedEventLogRotationAndIntegrity);
    }

    private static void repositoryCrudAndFiltering() {
        InMemoryRepository repo = new InMemoryRepository();
        WorkflowSpec wf = WorkflowSpec.builder()
                .id("wf-store")
                .name("store-wf")
                .addStage(new WorkflowSpec.StageSpec("s1", "VALIDATION", JsonValue.emptyObject(), true))
                .build();
        repo.saveWorkflow(wf);
        assertTrue(repo.findWorkflow("wf-store").isPresent());

        TaskDefinition t1 = TaskDefinition.builder().id("t1").workflowId("wf-store").name("n1").status(TaskStatus.QUEUED).build();
        TaskDefinition t2 = TaskDefinition.builder().id("t2").workflowId("wf-store").name("n2").status(TaskStatus.COMPLETED).build();
        repo.saveTask(t1);
        repo.saveTask(t2);

        List<TaskDefinition> completed = repo.listTasks(TaskStatus.COMPLETED, "wf-store", 0, 10);
        assertEquals(1, completed.size());
        assertEquals("t2", completed.get(0).getId());
        assertEquals(2L, repo.summaryMetrics().getLong("tasksTotal", 0L));
    }

    private static void segmentedEventLogRotationAndIntegrity() throws IOException {
        Path tempDir = Files.createTempDirectory("nexusflow-log-test-");
        try (SegmentedEventLog log = new SegmentedEventLog(tempDir, 300L)) {
            for (int i = 0; i < 6; i++) {
                log.append(AuditEvent.builder()
                        .eventType("TEST_EVENT")
                        .entityType("TASK")
                        .entityId("task-" + (i % 2))
                        .details(JsonValue.objectBuilder().put("index", i).put("pad", "nexusflow-payload-data").build())
                        .build());
            }
            assertTrue(log.segmentCount() >= 2, "Expected log rotation into multiple segments");
            assertTrue(log.verifyIntegrity());
            assertEquals(6L, log.getLastSequenceId());

            List<AuditEvent> all = log.readFrom(1L, 100);
            assertEquals(6, all.size());
            assertEquals(1L, all.get(0).getSequenceId());
            assertEquals(6L, all.get(5).getSequenceId());

            List<AuditEvent> taskZero = log.readByEntity("task-0");
            assertEquals(3, taskZero.size());
        } finally {
            deleteRecursive(tempDir);
        }
    }

    private static void deleteRecursive(Path root) throws IOException {
        if (!Files.exists(root)) {
            return;
        }
        try (var stream = Files.walk(root)) {
            List<Path> paths = stream.sorted((a, b) -> b.compareTo(a)).toList();
            for (Path p : paths) {
                Files.deleteIfExists(p);
            }
        }
    }
}
