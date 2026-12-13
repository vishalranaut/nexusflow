package dev.nexusflow;

import dev.nexusflow.api.HttpApiServer;
import dev.nexusflow.scheduler.RetryPolicy;
import dev.nexusflow.scheduler.TokenBucketRateLimiter;
import dev.nexusflow.store.InMemoryRepository;
import dev.nexusflow.store.SegmentedEventLog;
import dev.nexusflow.worker.CheckpointManager;
import dev.nexusflow.worker.RustBridgeClient;
import dev.nexusflow.worker.TaskExecutor;
import dev.nexusflow.worker.WorkerPool;

import java.nio.file.Path;
import java.util.concurrent.CountDownLatch;

/**
 * CLI and HTTP server entrypoint for the NexusFlow Java worker node.
 */
public final class Main {

    public record CliConfig(
            int port,
            int workers,
            String rustUrl,
            Path dataDir,
            int rateLimitPerSecond,
            boolean showHelp) {
    }

    private Main() {
    }

    public static void main(String[] args) throws Exception {
        CliConfig config = parseArgs(args);
        if (config.showHelp()) {
            printHelp();
            return;
        }

        Path eventsDir = config.dataDir().resolve("events");
        Path checkpointsDir = config.dataDir().resolve("checkpoints");

        InMemoryRepository repository = new InMemoryRepository();
        SegmentedEventLog eventLog = new SegmentedEventLog(eventsDir);
        CheckpointManager checkpointManager = new CheckpointManager(checkpointsDir);
        RustBridgeClient rustBridgeClient = new RustBridgeClient(config.rustUrl());
        TaskExecutor taskExecutor = new TaskExecutor(repository, eventLog, rustBridgeClient, checkpointManager);

        TokenBucketRateLimiter rateLimiter = new TokenBucketRateLimiter(
                Math.max(10, config.rateLimitPerSecond()),
                Math.max(10, config.rateLimitPerSecond()));
        RetryPolicy retryPolicy = RetryPolicy.exponential(3, 100L, 2_000L);

        WorkerPool workerPool = new WorkerPool(
                config.workers(),
                1024,
                repository,
                taskExecutor,
                rateLimiter,
                retryPolicy);
        workerPool.start();

        HttpApiServer apiServer = new HttpApiServer(
                config.port(),
                repository,
                workerPool,
                eventLog,
                rustBridgeClient);
        apiServer.start();

        CountDownLatch shutdownLatch = new CountDownLatch(1);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            System.out.println("Shutting down NexusFlow java-worker...");
            apiServer.close();
            workerPool.close();
            try {
                eventLog.close();
            } catch (Exception ignored) {
            }
            shutdownLatch.countDown();
        }, "nexusflow-shutdown"));

        System.out.printf(
                "NexusFlow java-worker listening on http://localhost:%d (workers=%d, rustUrl=%s, dataDir=%s)%n",
                apiServer.getPort(),
                config.workers(),
                config.rustUrl().isBlank() ? "<disabled>" : config.rustUrl(),
                config.dataDir().toAbsolutePath());

        shutdownLatch.await();
    }

    public static CliConfig parseArgs(String[] args) {
        int port = 8080;
        int workers = Math.max(2, Runtime.getRuntime().availableProcessors());
        String rustUrl = "http://localhost:8090";
        Path dataDir = Path.of("data");
        int rateLimit = 500;
        boolean help = false;

        for (int i = 0; i < args.length; i++) {
            String arg = args[i];
            switch (arg) {
                case "--help", "-h" -> help = true;
                case "--port", "-p" -> port = Integer.parseInt(requireArgValue(args, ++i, arg));
                case "--workers", "-w" -> workers = Integer.parseInt(requireArgValue(args, ++i, arg));
                case "--rust-url" -> rustUrl = requireArgValue(args, ++i, arg);
                case "--data-dir" -> dataDir = Path.of(requireArgValue(args, ++i, arg));
                case "--rate-limit" -> rateLimit = Integer.parseInt(requireArgValue(args, ++i, arg));
                default -> {
                    if (arg.startsWith("--port=")) {
                        port = Integer.parseInt(arg.substring("--port=".length()));
                    } else if (arg.startsWith("--workers=")) {
                        workers = Integer.parseInt(arg.substring("--workers=".length()));
                    } else if (arg.startsWith("--rust-url=")) {
                        rustUrl = arg.substring("--rust-url=".length());
                    } else if (arg.startsWith("--data-dir=")) {
                        dataDir = Path.of(arg.substring("--data-dir=".length()));
                    } else if (arg.startsWith("--rate-limit=")) {
                        rateLimit = Integer.parseInt(arg.substring("--rate-limit=".length()));
                    } else {
                        throw new IllegalArgumentException("Unknown CLI option: " + arg);
                    }
                }
            }
        }
        return new CliConfig(port, workers, rustUrl, dataDir, rateLimit, help);
    }

    private static String requireArgValue(String[] args, int index, String flag) {
        if (index >= args.length) {
            throw new IllegalArgumentException("Missing value for flag: " + flag);
        }
        return args[index];
    }

    private static void printHelp() {
        System.out.println("""
                NexusFlow Java Worker (JDK 17+ zero-dependency)
                Usage:
                  java -cp build/main dev.nexusflow.Main [options]

                Options:
                  --port, -p <port>        HTTP API listen port (default: 8080)
                  --workers, -w <count>    Worker thread pool size (default: CPU cores)
                  --rust-url <url>         Rust compute engine base URL (default: http://localhost:8090)
                  --data-dir <path>        Directory for event logs & checkpoints (default: ./data)
                  --rate-limit <rps>       Task execution rate limit per second (default: 500)
                  --help, -h               Show this help message
                """);
    }
}
