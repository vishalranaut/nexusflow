package dev.nexusflow.scheduler;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/**
 * Thread-safe consistent hashing ring using SHA-256 and configurable virtual nodes
 * for partitioning tasks and data batches across worker nodes.
 */
public final class ConsistentHashRouter {

    public static final int DEFAULT_VIRTUAL_NODES = 128;

    private final int virtualNodes;
    private final NavigableMap<Long, String> ring = new TreeMap<>();
    private final Set<String> physicalNodes = new LinkedHashSet<>();
    private final ReadWriteLock rwLock = new ReentrantReadWriteLock();

    public ConsistentHashRouter() {
        this(DEFAULT_VIRTUAL_NODES);
    }

    public ConsistentHashRouter(int virtualNodes) {
        if (virtualNodes <= 0) {
            throw new IllegalArgumentException("virtualNodes must be positive: " + virtualNodes);
        }
        this.virtualNodes = virtualNodes;
    }

    public void addNode(String nodeId) {
        Objects.requireNonNull(nodeId, "nodeId must not be null");
        if (nodeId.isBlank()) {
            throw new IllegalArgumentException("nodeId must not be blank");
        }
        rwLock.writeLock().lock();
        try {
            if (!physicalNodes.add(nodeId)) {
                return;
            }
            for (int i = 0; i < virtualNodes; i++) {
                long hash = hash64(nodeId + "#vn-" + i);
                ring.put(hash, nodeId);
            }
        } finally {
            rwLock.writeLock().unlock();
        }
    }

    public void removeNode(String nodeId) {
        if (nodeId == null) {
            return;
        }
        rwLock.writeLock().lock();
        try {
            if (!physicalNodes.remove(nodeId)) {
                return;
            }
            for (int i = 0; i < virtualNodes; i++) {
                long hash = hash64(nodeId + "#vn-" + i);
                ring.remove(hash);
            }
        } finally {
            rwLock.writeLock().unlock();
        }
    }

    public Optional<String> route(String key) {
        Objects.requireNonNull(key, "key must not be null");
        rwLock.readLock().lock();
        try {
            if (ring.isEmpty()) {
                return Optional.empty();
            }
            long hash = hash64(key);
            Map.Entry<Long, String> entry = ring.ceilingEntry(hash);
            if (entry == null) {
                entry = ring.firstEntry();
            }
            return Optional.of(entry.getValue());
        } finally {
            rwLock.readLock().unlock();
        }
    }

    /**
     * Returns up to {@code replicas} distinct physical nodes clockwise from the key's hash.
     */
    public List<String> routeN(String key, int replicas) {
        Objects.requireNonNull(key, "key must not be null");
        if (replicas <= 0) {
            return Collections.emptyList();
        }
        rwLock.readLock().lock();
        try {
            if (ring.isEmpty()) {
                return Collections.emptyList();
            }
            int target = Math.min(replicas, physicalNodes.size());
            List<String> selected = new ArrayList<>(target);
            Set<String> seen = new LinkedHashSet<>(target);
            long hash = hash64(key);

            for (String node : ring.tailMap(hash, true).values()) {
                if (seen.add(node)) {
                    selected.add(node);
                    if (selected.size() == target) {
                        return selected;
                    }
                }
            }
            for (String node : ring.values()) {
                if (seen.add(node)) {
                    selected.add(node);
                    if (selected.size() == target) {
                        return selected;
                    }
                }
            }
            return selected;
        } finally {
            rwLock.readLock().unlock();
        }
    }

    public Set<String> getNodes() {
        rwLock.readLock().lock();
        try {
            return Collections.unmodifiableSet(new LinkedHashSet<>(physicalNodes));
        } finally {
            rwLock.readLock().unlock();
        }
    }

    public int nodeCount() {
        rwLock.readLock().lock();
        try {
            return physicalNodes.size();
        } finally {
            rwLock.readLock().unlock();
        }
    }

    public Map<String, Integer> getVirtualNodeDistribution() {
        rwLock.readLock().lock();
        try {
            Map<String, Integer> counts = new LinkedHashMap<>();
            for (String node : physicalNodes) {
                counts.put(node, 0);
            }
            for (String owner : ring.values()) {
                counts.merge(owner, 1, Integer::sum);
            }
            return counts;
        } finally {
            rwLock.readLock().unlock();
        }
    }

    private static long hash64(String key) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            byte[] digest = md.digest(key.getBytes(StandardCharsets.UTF_8));
            long h = 0L;
            for (int i = 0; i < 8; i++) {
                h = (h << 8) | (digest[i] & 0xFFL);
            }
            return h;
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 algorithm not available", e);
        }
    }
}
