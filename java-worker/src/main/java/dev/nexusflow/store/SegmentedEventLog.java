package dev.nexusflow.store;

import dev.nexusflow.json.JsonParser;
import dev.nexusflow.json.JsonValue;
import dev.nexusflow.model.AuditEvent;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.Closeable;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;
import java.util.stream.Stream;
import java.util.zip.CRC32;

/**
 * Append-only segmented write-ahead event log storing {@link AuditEvent} records
 * as CRC32-checksummed JSON lines with automatic segment rotation.
 */
public final class SegmentedEventLog implements Closeable {

    public static final long DEFAULT_MAX_SEGMENT_BYTES = 1024L * 1024L;
    private static final String SEGMENT_PREFIX = "segment-";
    private static final String SEGMENT_SUFFIX = ".jsonl";

    private final Path directory;
    private final long maxSegmentBytes;
    private final ReentrantLock writeLock = new ReentrantLock();
    private final AtomicLong nextSequence = new AtomicLong(1L);

    private int activeSegmentIndex = 1;
    private Path activeSegmentPath;
    private BufferedWriter activeWriter;
    private long activeSegmentBytes = 0L;
    private boolean closed = false;

    public SegmentedEventLog(Path directory) throws IOException {
        this(directory, DEFAULT_MAX_SEGMENT_BYTES);
    }

    public SegmentedEventLog(Path directory, long maxSegmentBytes) throws IOException {
        this.directory = Objects.requireNonNull(directory, "directory must not be null");
        if (maxSegmentBytes < 256L) {
            throw new IllegalArgumentException("maxSegmentBytes must be >= 256");
        }
        this.maxSegmentBytes = maxSegmentBytes;
        Files.createDirectories(directory);
        initializeFromDisk();
    }

    private void initializeFromDisk() throws IOException {
        List<Path> segments = listSegmentFiles();
        long maxSeq = 0L;
        if (segments.isEmpty()) {
            activeSegmentIndex = 1;
            openSegmentForAppend(activeSegmentIndex);
            return;
        }
        for (Path seg : segments) {
            try (BufferedReader reader = Files.newBufferedReader(seg, StandardCharsets.UTF_8)) {
                String line;
                while ((line = reader.readLine()) != null) {
                    if (line.isBlank()) {
                        continue;
                    }
                    AuditEvent event = parseLine(line, false);
                    if (event != null && event.getSequenceId() > maxSeq) {
                        maxSeq = event.getSequenceId();
                    }
                }
            }
        }
        nextSequence.set(maxSeq + 1L);
        Path lastSegment = segments.get(segments.size() - 1);
        activeSegmentIndex = parseSegmentIndex(lastSegment.getFileName().toString());
        openSegmentForAppend(activeSegmentIndex);
    }

    private void openSegmentForAppend(int index) throws IOException {
        if (activeWriter != null) {
            activeWriter.close();
        }
        activeSegmentIndex = index;
        activeSegmentPath = directory.resolve(String.format("%s%06d%s", SEGMENT_PREFIX, index, SEGMENT_SUFFIX));
        activeSegmentBytes = Files.exists(activeSegmentPath) ? Files.size(activeSegmentPath) : 0L;
        activeWriter = Files.newBufferedWriter(
                activeSegmentPath,
                StandardCharsets.UTF_8,
                StandardOpenOption.CREATE,
                StandardOpenOption.APPEND);
    }

    public AuditEvent append(AuditEvent event) throws IOException {
        Objects.requireNonNull(event, "event must not be null");
        writeLock.lock();
        try {
            if (closed) {
                throw new IllegalStateException("SegmentedEventLog is closed");
            }
            long seq = nextSequence.getAndIncrement();
            AuditEvent sequenced = event.withSequenceId(seq);
            String json = sequenced.toJson().toJson();
            long crc = computeCrc32(json);
            String recordLine = crc + "|" + json + "\n";
            byte[] bytes = recordLine.getBytes(StandardCharsets.UTF_8);

            if (activeSegmentBytes > 0 && activeSegmentBytes + bytes.length > maxSegmentBytes) {
                openSegmentForAppend(activeSegmentIndex + 1);
            }

            activeWriter.write(recordLine);
            activeWriter.flush();
            activeSegmentBytes += bytes.length;
            return sequenced;
        } finally {
            writeLock.unlock();
        }
    }

    public List<AuditEvent> readFrom(long fromSequence, int limit) throws IOException {
        List<AuditEvent> results = new ArrayList<>();
        for (Path seg : listSegmentFiles()) {
            try (BufferedReader reader = Files.newBufferedReader(seg, StandardCharsets.UTF_8)) {
                String line;
                while ((line = reader.readLine()) != null) {
                    if (line.isBlank()) {
                        continue;
                    }
                    AuditEvent event = parseLine(line, true);
                    if (event != null && event.getSequenceId() >= fromSequence) {
                        results.add(event);
                        if (limit > 0 && results.size() >= limit) {
                            return Collections.unmodifiableList(results);
                        }
                    }
                }
            }
        }
        return Collections.unmodifiableList(results);
    }

    public List<AuditEvent> readByEntity(String entityId) throws IOException {
        if (entityId == null || entityId.isBlank()) {
            return Collections.emptyList();
        }
        List<AuditEvent> results = new ArrayList<>();
        for (Path seg : listSegmentFiles()) {
            try (BufferedReader reader = Files.newBufferedReader(seg, StandardCharsets.UTF_8)) {
                String line;
                while ((line = reader.readLine()) != null) {
                    if (line.isBlank()) {
                        continue;
                    }
                    AuditEvent event = parseLine(line, true);
                    if (event != null && entityId.equals(event.getEntityId())) {
                        results.add(event);
                    }
                }
            }
        }
        return Collections.unmodifiableList(results);
    }

    public boolean verifyIntegrity() throws IOException {
        for (Path seg : listSegmentFiles()) {
            try (BufferedReader reader = Files.newBufferedReader(seg, StandardCharsets.UTF_8)) {
                String line;
                while ((line = reader.readLine()) != null) {
                    if (line.isBlank()) {
                        continue;
                    }
                    try {
                        parseLine(line, true);
                    } catch (IllegalStateException ex) {
                        return false;
                    }
                }
            }
        }
        return true;
    }

    public int segmentCount() throws IOException {
        return listSegmentFiles().size();
    }

    public long getLastSequenceId() {
        return nextSequence.get() - 1L;
    }

    public List<Path> listSegmentFiles() throws IOException {
        List<Path> segments = new ArrayList<>();
        try (Stream<Path> stream = Files.list(directory)) {
            stream.filter(p -> {
                String name = p.getFileName().toString();
                return name.startsWith(SEGMENT_PREFIX) && name.endsWith(SEGMENT_SUFFIX);
            }).forEach(segments::add);
        }
        segments.sort(Comparator.comparingInt(p -> parseSegmentIndex(p.getFileName().toString())));
        return segments;
    }

    private static int parseSegmentIndex(String filename) {
        String numPart = filename.substring(SEGMENT_PREFIX.length(), filename.length() - SEGMENT_SUFFIX.length());
        return Integer.parseInt(numPart);
    }

    private static AuditEvent parseLine(String line, boolean verifyChecksum) {
        int sep = line.indexOf('|');
        if (sep <= 0) {
            if (verifyChecksum) {
                throw new IllegalStateException("Malformed event log line without checksum");
            }
            return null;
        }
        long expectedCrc = Long.parseLong(line.substring(0, sep));
        String jsonStr = line.substring(sep + 1);
        if (verifyChecksum) {
            long actualCrc = computeCrc32(jsonStr);
            if (expectedCrc != actualCrc) {
                throw new IllegalStateException(
                        "CRC32 mismatch in event log: expected=" + expectedCrc + ", actual=" + actualCrc);
            }
        }
        JsonValue json = JsonParser.parse(jsonStr);
        return AuditEvent.fromJson(json);
    }

    private static long computeCrc32(String data) {
        CRC32 crc32 = new CRC32();
        crc32.update(data.getBytes(StandardCharsets.UTF_8));
        return crc32.getValue();
    }

    @Override
    public void close() throws IOException {
        writeLock.lock();
        try {
            closed = true;
            if (activeWriter != null) {
                activeWriter.flush();
                activeWriter.close();
                activeWriter = null;
            }
        } finally {
            writeLock.unlock();
        }
    }
}
