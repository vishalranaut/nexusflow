package dev.nexusflow;

import dev.nexusflow.api.HttpApiServer;
import dev.nexusflow.json.JsonParser;
import dev.nexusflow.json.JsonValue;
import dev.nexusflow.scheduler.RetryPolicy;
import dev.nexusflow.scheduler.TokenBucketRateLimiter;
import dev.nexusflow.store.InMemoryRepository;
import dev.nexusflow.store.SegmentedEventLog;
import dev.nexusflow.worker.CheckpointManager;
import dev.nexusflow.worker.RustBridgeClient;
import dev.nexusflow.worker.TaskExecutor;
import dev.nexusflow.worker.WorkerPool;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static dev.nexusflow.TestRunner.assertEquals;
import static dev.nexusflow.TestRunner.assertTrue;

/**
 * Integration tests for {@link HttpApiServer} endpoints using {@link HttpClient}.
 */
public final class ApiServerTest {

    private ApiServerTest() {
    }

    public static void register(TestRunner runner) {
        runner.add("ApiServerTest", "healthWorkflowTaskMetricsAndPipelineEndpoints",
                ApiServerTest::healthWorkflowTaskMetricsAndPipelineEndpoints);
    }

    private static void healthWorkflowTaskMetricsAndPipelineEndpoints() throws Exception {
        Path tempDir = Files.createTempDirectory("nexusflow-api-test-");
        InMemoryRepository repo = new InMemoryRepository();
        try (SegmentedEventLog log = new SegmentedEventLog(tempDir.resolve("events"));
             WorkerPool pool = new WorkerPool(
                     2,
                     64,
                     repo,
                     new TaskExecutor(repo, log, new RustBridgeClient(""), new CheckpointManager(tempDir.resolve("ckpt"))),
                     new TokenBucketRateLimiter(100.0, 100.0),
                     RetryPolicy.noRetry())) {
            pool.start();
            try (HttpApiServer server = new HttpApiServer(0, repo, pool, log, new RustBridgeClient(""))) {
                server.start();
                String baseUrl = "http://localhost:" + server.getPort();
                HttpClient client = HttpClient.newHttpClient();

                // 1. Health
                HttpResponse<String> health = client.send(
                        HttpRequest.newBuilder(URI.create(baseUrl + "/api/v1/health")).GET().build(),
                        HttpResponse.BodyHandlers.ofString());
                assertEquals(200, health.statusCode());
                assertEquals("UP", JsonParser.parse(health.body()).getString("status", ""));

                // 2. Create workflow
                String wfPayload = """
                        {
                          "id": "wf-api-1",
                          "name": "api-test-workflow",
                          "stages": [
                            { "name": "upper", "type": "TRANSFORM", "config": { "rules": [ { "op": "UPPERCASE", "source": "name", "target": "name" } ] } }
                          ]
                        }
                        """;
                HttpResponse<String> wfResp = client.send(
                        HttpRequest.newBuilder(URI.create(baseUrl + "/api/v1/workflows"))
                                .header("Content-Type", "application/json")
                                .POST(HttpRequest.BodyPublishers.ofString(wfPayload))
                                .build(),
                        HttpResponse.BodyHandlers.ofString());
                assertEquals(201, wfResp.statusCode());

                // 3. Run pipeline synchronously
                String runPayload = """
                        {
                          "workflowId": "wf-api-1",
                          "records": [ { "name": "alice" }, { "name": "bob" } ]
                        }
                        """;
                HttpResponse<String> runResp = client.send(
                        HttpRequest.newBuilder(URI.create(baseUrl + "/api/v1/pipeline/run"))
                                .header("Content-Type", "application/json")
                                .POST(HttpRequest.BodyPublishers.ofString(runPayload))
                                .build(),
                        HttpResponse.BodyHandlers.ofString());
                assertEquals(200, runResp.statusCode());
                JsonValue runJson = JsonParser.parse(runResp.body());
                assertEquals("ALICE", runJson.get("outputBatch").get("records").get(0).getString("name", ""));

                // 4. Submit async task
                String taskPayload = """
                        {
                          "id": "task-api-1",
                          "workflowId": "wf-api-1",
                          "name": "async-noop",
                          "stageType": "NOOP",
                          "priority": 8
                        }
                        """;
                HttpResponse<String> taskResp = client.send(
                        HttpRequest.newBuilder(URI.create(baseUrl + "/api/v1/tasks"))
                                .header("Content-Type", "application/json")
                                .POST(HttpRequest.BodyPublishers.ofString(taskPayload))
                                .build(),
                        HttpResponse.BodyHandlers.ofString());
                assertEquals(202, taskResp.statusCode());

                // Wait briefly for worker pool to finish task
                Thread.sleep(250);

                HttpResponse<String> taskGet = client.send(
                        HttpRequest.newBuilder(URI.create(baseUrl + "/api/v1/tasks/task-api-1")).GET().build(),
                        HttpResponse.BodyHandlers.ofString());
                assertEquals(200, taskGet.statusCode());
                assertEquals("COMPLETED", JsonParser.parse(taskGet.body()).get("task").getString("status", ""));

                // 5. Workers & Metrics
                HttpResponse<String> workersResp = client.send(
                        HttpRequest.newBuilder(URI.create(baseUrl + "/api/v1/workers")).GET().build(),
                        HttpResponse.BodyHandlers.ofString());
                assertEquals(200, workersResp.statusCode());
                assertEquals(2, JsonParser.parse(workersResp.body()).getInt("count", 0));

                HttpResponse<String> metricsResp = client.send(
                        HttpRequest.newBuilder(URI.create(baseUrl + "/api/v1/metrics")).GET().build(),
                        HttpResponse.BodyHandlers.ofString());
                assertEquals(200, metricsResp.statusCode());
                assertTrue(JsonParser.parse(metricsResp.body()).has("workerPool"));
            }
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
