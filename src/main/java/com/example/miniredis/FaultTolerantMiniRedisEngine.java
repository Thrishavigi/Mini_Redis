package com.example.miniredis;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.ConcurrentHashMap;


final class FaultTolerantMiniRedisEngine {
    private static final int SOCKET_TIMEOUT_MS = 750;
    private static final int DEFAULT_MAX_KEYS_PER_USER = 10000; // Configurable max keys
    private static final int REPLICATION_FACTOR = 3; // Number of nodes to replicate to (including primary)
    private static final int WRITE_QUORUM = 2; // Minimum nodes required for write to succeed (including primary)

    private final ConcurrentHashMap<String, ConcurrentHashMap<String, Entry>> localUserStores = new ConcurrentHashMap<>();
    private final ConsistentHashRing ring = new ConsistentHashRing();
    private final Node localNode;
    private final PersistenceManager persistence;
    private final MetricsCollector metrics = new MetricsCollector();

    FaultTolerantMiniRedisEngine(Node localNode, List<Node> clusterNodes, PersistenceManager persistence) {
        this.localNode = localNode;
        this.persistence = persistence;
        List<Node> nodes = clusterNodes == null || clusterNodes.isEmpty() ? List.of(localNode) : clusterNodes;
        boolean localFound = false;
        for (Node node : nodes) {
            ring.addNode(node);
            if (node.id().equals(localNode.id())) {
                localFound = true;
            }
        }
        if (!localFound) {
            ring.addNode(localNode);
        }
    }

    String authenticate(List<String> command) {
        ensureArgs(command, 2, "AUTH username");
        return command.get(1);
    }

    RespValue execute(List<String> rawCommand, String currentUser) {
        long startTime = System.currentTimeMillis();
        try {
            RespValue result = executeInternal(rawCommand, currentUser);
            long latency = System.currentTimeMillis() - startTime;
            String command = rawCommand != null && !rawCommand.isEmpty() ? rawCommand.get(0).toUpperCase(Locale.ROOT) : "UNKNOWN";
            
            // Track as hit for GET, miss for other operations (simplified)
            if ("GET".equals(command)) {
                if (result.kind == RespValue.Kind.BULK && result.text != null) {
                    metrics.recordHit(command, latency);
                } else {
                    metrics.recordMiss(command, latency);
                }
            } else {
                metrics.recordCommand(command, latency);
            }
            
            return result;
        } catch (Exception e) {
            long latency = System.currentTimeMillis() - startTime;
            String command = rawCommand != null && !rawCommand.isEmpty() ? rawCommand.get(0).toUpperCase(Locale.ROOT) : "UNKNOWN";
            metrics.recordCommand(command, latency);
            throw e;
        }
    }
    
    private RespValue executeInternal(List<String> rawCommand, String currentUser) {
        if (rawCommand == null || rawCommand.isEmpty()) {
            throw new IllegalArgumentException("Empty command");
        }

        List<String> command = new ArrayList<>(rawCommand);
        String name = command.get(0).toUpperCase(Locale.ROOT);

        switch (name) {
            case "PING" -> {
                if (command.size() > 1) {
                    return RespValue.bulk(command.get(1));
                }
                return RespValue.simple("PONG");
            }
            case "ECHO" -> {
                ensureArgs(command, 2, "ECHO requires one argument");
                return RespValue.bulk(command.get(1));
            }
            case "SET", "GET", "DEL", "EXISTS", "EXPIRE", "TTL" -> {
                return executeKeyCommand(command, currentUser);
            }
            case "KEYS" -> {
                requireAuthenticated(currentUser);
                ensureArgs(command, 2, "KEYS pattern");
                return aggregateKeys(currentUser, command.get(1));
            }
            case "FLUSHALL" -> {
                requireAuthenticated(currentUser);
                flushClusterUser(currentUser);
                return RespValue.simple("OK");
            }
            case "INFO" -> {
                String info = "mini_redis_version:1.0.0\r\n" +
                        "nodes:" + ring.nodeCount() + "\r\n" +
                        "local_node:" + localNode + "\r\n" +
                        "current_user:" + (currentUser == null ? "(none)" : currentUser) + "\r\n";
                return RespValue.bulk(info);
            }
            case "METRICS" -> {
                return RespValue.bulk(getMetrics());
            }
            case "CLUSTER" -> {
                ensureArgs(command, 2, "CLUSTER subcommand");
                return executeClusterCommand(command);
            }
            case "ROUTE" -> {
                ensureArgs(command, 3, "ROUTE user command [args...]");
                String routeUser = decodeUser(command.get(1));
                return executeLocal(new ArrayList<>(command.subList(2, command.size())), routeUser, true);
            }
            case "SYNCSET" -> {
                ensureArgs(command, 5, "SYNCSET user key value expireAtMillis");
                applySyncSet(decodeUser(command.get(1)), command.get(2), command.get(3), Long.parseLong(command.get(4)));
                return RespValue.simple("OK");
            }
            case "SYNCDEL" -> {
                ensureArgs(command, 3, "SYNCDEL user key");
                applySyncDel(decodeUser(command.get(1)), command.get(2));
                return RespValue.simple("OK");
            }
            case "SYNCEXPIRE" -> {
                ensureArgs(command, 4, "SYNCEXPIRE user key expireAtMillis");
                applySyncExpire(decodeUser(command.get(1)), command.get(2), Long.parseLong(command.get(3)));
                return RespValue.simple("OK");
            }
            case "SYNCFLUSHALL" -> {
                ensureArgs(command, 2, "SYNCFLUSHALL user");
                localUserStores.remove(decodeUser(command.get(1)));
                return RespValue.simple("OK");
            }
            case "LOCALKEYS" -> {
                ensureArgs(command, 3, "LOCALKEYS user pattern");
                return localKeys(decodeUser(command.get(1)), command.get(2));
            }
            case "LOCALFLUSH" -> {
                ensureArgs(command, 2, "LOCALFLUSH user");
                localUserStores.remove(decodeUser(command.get(1)));
                return RespValue.simple("OK");
            }
            default -> throw new IllegalArgumentException("ERR unknown command '" + command.get(0) + "'");
        }
    }

    void cleanupExpiredEntries() {
        for (ConcurrentHashMap<String, Entry> userStore : localUserStores.values()) {
            userStore.entrySet().removeIf(entry -> entry.getValue().isExpired());
        }
    }

    ConcurrentHashMap<String, ConcurrentHashMap<String, Entry>> getLocalUserStores() {
        return localUserStores;
    }
    
    String getMetrics() {
        return metrics.getMetricsString();
    }

    private RespValue executeKeyCommand(List<String> command, String currentUser) {
        requireAuthenticated(currentUser);
        String key = command.get(1);
        Node activeOwner = resolveActiveNode(key);
        if (activeOwner == null) {
            throw new IllegalStateException("No nodes available");
        }
        String cmd = command.get(0).toUpperCase(Locale.ROOT);
        // For read commands, if primary is unreachable, try replicas
        boolean isRead = "GET".equals(cmd) || "EXISTS".equals(cmd) || "TTL".equals(cmd);
        if (activeOwner.id().equals(localNode.id())) {
            return executeLocal(command, currentUser, true);
        }
        try {
            return sendRemote(activeOwner, currentUser, command);
        } catch (Exception e) {
            if (isRead) {
                // Try replicas in order
                List<Node> replicas = resolveReplicaNodes(key, activeOwner.id());
                for (Node replica : replicas) {
                    try {
                        if (replica.id().equals(localNode.id())) {
                            return executeLocal(command, currentUser, false); // Don't replicate reads
                        } else {
                            return sendRemote(replica, currentUser, command);
                        }
                    } catch (Exception ignored) {
                        // Try next replica
                    }
                }
            }
            throw new IllegalStateException("All replicas unreachable for key '" + key + "': " + e.getMessage(), e);
        }
    }

    private RespValue executeLocal(List<String> command, String currentUser, boolean replicateWrites) {
        String name = command.get(0).toUpperCase(Locale.ROOT);
        switch (name) {
            case "SET" -> {
                ensureArgs(command, 3, "SET key value [ttl|EX seconds|PX milliseconds]");
                long expireAt = parseExpireAt(command);
                ConcurrentHashMap<String, Entry> store = userStore(currentUser);
                evictLRUIfNeeded(currentUser, store);
                store.put(command.get(1), new Entry(command.get(2), expireAt));
                if (replicateWrites) {
                    replicateSet(currentUser, command.get(1), command.get(2), expireAt);
                    if (persistence != null) {
                        try {
                            persistence.appendCommand(currentUser, "SYNCSET", List.of(command.get(1), command.get(2), Long.toString(expireAt)));
                        } catch (IOException e) {
                            System.err.println("Warning: Failed to persist SET: " + e.getMessage());
                        }
                    }
                }
                return RespValue.simple("OK");
            }
            case "GET" -> {
                ensureArgs(command, 2, "GET key");
                Entry entry = getEntry(currentUser, command.get(1));
                if (entry != null) {
                    entry.updateAccessTime();
                }
                return entry == null ? RespValue.nullBulk() : RespValue.bulk(entry.value);
            }
            case "DEL" -> {
                ensureArgs(command, 2, "DEL key [key ...]");
                long deleted = 0;
                ConcurrentHashMap<String, Entry> userStore = userStore(currentUser);
                for (int i = 1; i < command.size(); i++) {
                    deleted += userStore.remove(command.get(i)) != null ? 1 : 0;
                }
                if (replicateWrites) {
                    replicateDel(currentUser, command.subList(1, command.size()));
                    if (persistence != null) {
                        try {
                            for (int i = 1; i < command.size(); i++) {
                                persistence.appendCommand(currentUser, "SYNCDEL", List.of(command.get(i)));
                            }
                        } catch (IOException e) {
                            System.err.println("Warning: Failed to persist DEL: " + e.getMessage());
                        }
                    }
                }
                return RespValue.integer(deleted);
            }
            case "EXISTS" -> {
                ensureArgs(command, 2, "EXISTS key [key ...]");
                long count = 0;
                for (int i = 1; i < command.size(); i++) {
                    if (getEntry(currentUser, command.get(i)) != null) {
                        count++;
                    }
                }
                return RespValue.integer(count);
            }
            case "EXPIRE" -> {
                ensureArgs(command, 3, "EXPIRE key seconds");
                long ttlMillis = Duration.ofSeconds(Long.parseLong(command.get(2))).toMillis();
                long expireAt = System.currentTimeMillis() + ttlMillis;
                Entry updated = updateExpiry(currentUser, command.get(1), expireAt);
                if (replicateWrites && updated != null) {
                    replicateExpire(currentUser, command.get(1), expireAt);
                    if (persistence != null) {
                        try {
                            persistence.appendCommand(currentUser, "SYNCEXPIRE", List.of(command.get(1), Long.toString(expireAt)));
                        } catch (IOException e) {
                            System.err.println("Warning: Failed to persist EXPIRE: " + e.getMessage());
                        }
                    }
                }
                return RespValue.integer(updated == null ? 0 : 1);
            }
            case "TTL" -> {
                ensureArgs(command, 2, "TTL key");
                Entry entry = getEntry(currentUser, command.get(1));
                if (entry == null) {
                    return RespValue.integer(-2);
                }
                if (entry.expireAtMillis < 0) {
                    return RespValue.integer(-1);
                }
                long remaining = (entry.expireAtMillis - System.currentTimeMillis()) / 1000L;
                return RespValue.integer(Math.max(remaining, -2));
            }
            default -> throw new IllegalArgumentException("ERR unknown command '" + command.get(0) + "'");
        }
    }

    private RespValue executeClusterCommand(List<String> command) {
        String subcommand = command.get(1).toUpperCase(Locale.ROOT);
        return switch (subcommand) {
            case "NODES" -> {
                List<RespValue> items = new ArrayList<>();
                for (Node node : ring.nodes()) {
                    items.add(RespValue.bulk(node.toString()));
                }
                yield RespValue.array(items);
            }
            case "KEYNODE" -> {
                ensureArgs(command, 3, "CLUSTER KEYNODE key");
                Node node = resolveActiveNode(command.get(2));
                yield node == null ? RespValue.error("No nodes available") : RespValue.bulk(node.toString());
            }
            default -> throw new IllegalArgumentException("Unknown CLUSTER subcommand: " + command.get(1));
        };
    }

    private RespValue aggregateKeys(String currentUser, String pattern) {
        LinkedHashSet<String> keys = new LinkedHashSet<>();
        for (Node node : ring.nodes()) {
            RespValue response = node.id().equals(localNode.id())
                    ? localKeys(currentUser, pattern)
                    : sendRemote(node, currentUser, List.of("LOCALKEYS", encodeUser(currentUser), pattern));
            if (response.kind == RespValue.Kind.ARRAY) {
                for (RespValue item : response.items) {
                    if (item.text != null) {
                        keys.add(item.text);
                    }
                }
            }
        }
        List<RespValue> items = new ArrayList<>();
        for (String key : keys) {
            items.add(RespValue.bulk(key));
        }
        return RespValue.array(items);
    }

    private void flushClusterUser(String currentUser) {
        for (Node node : ring.nodes()) {
            if (node.id().equals(localNode.id())) {
                localUserStores.remove(currentUser);
                if (persistence != null) {
                    try {
                        persistence.appendCommand(currentUser, "SYNCFLUSHALL", List.of());
                    } catch (IOException e) {
                        System.err.println("Warning: Failed to persist FLUSHALL: " + e.getMessage());
                    }
                }
            } else {
                sendRemote(node, currentUser, List.of("SYNCFLUSHALL", encodeUser(currentUser)));
            }
        }
    }

    private RespValue localKeys(String currentUser, String pattern) {
        List<String> keys = new ArrayList<>();
        ConcurrentHashMap<String, Entry> userStore = localUserStores.get(currentUser);
        if (userStore != null) {
            for (String key : userStore.keySet()) {
                if (matches(pattern, key) && localNode.id().equals(resolveActiveNode(key).id())) {
                    keys.add(key);
                }
            }
        }
        Collections.sort(keys);
        List<RespValue> items = new ArrayList<>();
        for (String key : keys) {
            items.add(RespValue.bulk(key));
        }
        return RespValue.array(items);
    }

    private Node resolveActiveNode(String key) {
        for (Node candidate : ring.nodesForKey(key)) {
            if (isReachable(candidate)) {
                return candidate;
            }
        }
        return null;
    }

    private RespValue sendRemote(Node target, String currentUser, List<String> command) {
        try {
            return PeerCodec.send(target.address(), buildRemoteCommand(currentUser, command));
        } catch (IOException e) {
            // Fallback logic: just try next replica if available
            List<Node> replicas = resolveReplicaNodes(command.get(1), target.id());
            Node fallback = null;
            for (Node n : replicas) {
                if (!n.id().equals(target.id())) {
                    fallback = n;
                    break;
                }
            }
            if (fallback != null && !fallback.id().equals(target.id())) {
                try {
                    return PeerCodec.send(fallback.address(), buildRemoteCommand(currentUser, command));
                } catch (IOException retryError) {
                    throw new IllegalStateException("Failed to contact node " + target + " or fallback " + fallback + ": " + retryError.getMessage(), retryError);
                }
            }
            throw new IllegalStateException("Failed to contact node " + target + ": " + e.getMessage(), e);
        }
    }


    /**
     * Returns up to (REPLICATION_FACTOR-1) reachable replica nodes for the given key, excluding the primary.
     */
    private List<Node> resolveReplicaNodes(String key, String primaryNodeId) {
        List<Node> replicas = new ArrayList<>();
        boolean afterPrimary = false;
        for (Node candidate : ring.nodesForKey(key)) {
            if (!afterPrimary) {
                afterPrimary = candidate.id().equals(primaryNodeId);
                continue;
            }
            if (!candidate.id().equals(primaryNodeId) && isReachable(candidate)) {
                replicas.add(candidate);
                if (replicas.size() >= REPLICATION_FACTOR - 1) break;
            }
        }
        return replicas;
    }


    private void replicateSet(String currentUser, String key, String value, long expireAt) {
        List<Node> replicas = resolveReplicaNodes(key, localNode.id());
        int success = 1; // local write always succeeds
        for (Node replica : replicas) {
            try {
                PeerCodec.send(replica.address(), List.of("SYNCSET", encodeUser(currentUser), key, value, Long.toString(expireAt)));
                success++;
            } catch (IOException ignored) {
                // Best effort: log or track failed replicas for delayed sync if desired.
            }
        }
        if (success < WRITE_QUORUM) {
            throw new IllegalStateException("Write failed: only replicated to " + success + " nodes (quorum=" + WRITE_QUORUM + ")");
        }
    }


    private void replicateDel(String currentUser, List<String> keys) {
        for (String key : keys) {
            List<Node> replicas = resolveReplicaNodes(key, localNode.id());
            int success = 1; // local write always succeeds
            for (Node replica : replicas) {
                try {
                    PeerCodec.send(replica.address(), List.of("SYNCDEL", encodeUser(currentUser), key));
                    success++;
                } catch (IOException ignored) {
                    // Best effort: log or track failed replicas for delayed sync if desired.
                }
            }
            if (success < WRITE_QUORUM) {
                throw new IllegalStateException("Delete failed: only replicated to " + success + " nodes (quorum=" + WRITE_QUORUM + ")");
            }
        }
    }


    private void replicateExpire(String currentUser, String key, long expireAt) {
        List<Node> replicas = resolveReplicaNodes(key, localNode.id());
        int success = 1; // local write always succeeds
        for (Node replica : replicas) {
            try {
                PeerCodec.send(replica.address(), List.of("SYNCEXPIRE", encodeUser(currentUser), key, Long.toString(expireAt)));
                success++;
            } catch (IOException ignored) {
                // Best effort: log or track failed replicas for delayed sync if desired.
            }
        }
        if (success < WRITE_QUORUM) {
            throw new IllegalStateException("Expire failed: only replicated to " + success + " nodes (quorum=" + WRITE_QUORUM + ")");
        }
    }

    private ConcurrentHashMap<String, Entry> userStore(String user) {
        return localUserStores.computeIfAbsent(user, ignored -> new ConcurrentHashMap<>());
    }

    private Entry getEntry(String user, String key) {
        ConcurrentHashMap<String, Entry> userStore = localUserStores.get(user);
        if (userStore == null) {
            return null;
        }
        return userStore.compute(key, (ignored, entry) -> {
            if (entry == null || entry.isExpired()) {
                return null;
            }
            return entry;
        });
    }

    private Entry updateExpiry(String user, String key, long expireAt) {
        ConcurrentHashMap<String, Entry> userStore = localUserStores.get(user);
        if (userStore == null) {
            return null;
        }
        return userStore.computeIfPresent(key, (ignored, current) -> current.isExpired() ? null : current.withExpireAt(expireAt));
    }
    
    private void evictLRUIfNeeded(String user, ConcurrentHashMap<String, Entry> userStore) {
        if (userStore.size() >= DEFAULT_MAX_KEYS_PER_USER) {
            // Find the entry with the least recent access time
            String lruKey = userStore.entrySet().stream()
                .min((a, b) -> Long.compare(a.getValue().lastAccessTimeMillis, b.getValue().lastAccessTimeMillis))
                .map(java.util.Map.Entry::getKey)
                .orElse(null);
            
            if (lruKey != null) {
                userStore.remove(lruKey);
            }
        }
    }

    private void applySyncSet(String user, String key, String value, long expireAt) {
        userStore(user).put(key, new Entry(value, expireAt));
    }

    private void applySyncDel(String user, String key) {
        ConcurrentHashMap<String, Entry> userStore = localUserStores.get(user);
        if (userStore != null) {
            userStore.remove(key);
        }
    }

    private void applySyncExpire(String user, String key, long expireAt) {
        updateExpiry(user, key, expireAt);
    }

    private long parseExpireAt(List<String> command) {
        if (command.size() == 4 && !isExplicitExpiryMode(command.get(3))) {
            return System.currentTimeMillis() + Duration.ofSeconds(Long.parseLong(command.get(3))).toMillis();
        }
        if (command.size() > 3) {
            ensureArgs(command, 5, "SET key value [ttl|EX seconds|PX milliseconds]");
            String mode = command.get(3).toUpperCase(Locale.ROOT);
            long amount = Long.parseLong(command.get(4));
            return switch (mode) {
                case "EX" -> System.currentTimeMillis() + Duration.ofSeconds(amount).toMillis();
                case "PX" -> System.currentTimeMillis() + amount;
                default -> throw new IllegalArgumentException("Unsupported SET option: " + mode);
            };
        }
        return -1L;
    }

    private boolean isReachable(Node node) {
        int colon = node.address().lastIndexOf(':');
        if (colon <= 0 || colon == node.address().length() - 1) {
            return false;
        }
        String host = node.address().substring(0, colon);
        int port = Integer.parseInt(node.address().substring(colon + 1));
        try (Socket socket = new Socket()) {
            socket.connect(new InetSocketAddress(host, port), SOCKET_TIMEOUT_MS);
            return true;
        } catch (IOException e) {
            return false;
        }
    }

    private static String encodeUser(String user) {
        return user == null ? "-" : user;
    }

    private static String decodeUser(String token) {
        return "-".equals(token) ? null : token;
    }

    private static void requireAuthenticated(String currentUser) {
        if (currentUser == null) {
            throw new IllegalStateException("NOAUTH Authentication required. Use AUTH <username>");
        }
    }

    private static void ensureArgs(List<String> command, int minArgs, String usage) {
        if (command.size() < minArgs) {
            throw new IllegalArgumentException(usage);
        }
    }

    private static boolean isExplicitExpiryMode(String value) {
        String mode = value.toUpperCase(Locale.ROOT);
        return "EX".equals(mode) || "PX".equals(mode);
    }

    private static boolean matches(String pattern, String value) {
        if ("*".equals(pattern)) {
            return true;
        }
        int star = pattern.indexOf('*');
        if (star < 0) {
            return pattern.equals(value);
        }
        String prefix = pattern.substring(0, star);
        String suffix = pattern.substring(star + 1);
        return value.startsWith(prefix) && value.endsWith(suffix);
    }

    private static List<String> buildRemoteCommand(String currentUser, List<String> command) {
        List<String> payload = new ArrayList<>(command.size() + 2);
        payload.add("ROUTE");
        payload.add(encodeUser(currentUser));
        payload.addAll(command);
        return payload;
    }
    public static final class RespValue {

        enum Kind { SIMPLE, ERROR, INTEGER, BULK, ARRAY }

        final Kind kind;
        final String text;
        final Long number;
        final List<RespValue> items;

        private RespValue(Kind kind, String text, Long number, List<RespValue> items) {
            this.kind = kind;
            this.text = text;
            this.number = number;
            this.items = items;
        }

        static RespValue simple(String text) {
            return new RespValue(Kind.SIMPLE, text, null, null);
        }

        static RespValue error(String text) {
            return new RespValue(Kind.ERROR, text, null, null);
        }

        static RespValue integer(long number) {
            return new RespValue(Kind.INTEGER, null, number, null);
        }

        static RespValue bulk(String text) {
            return new RespValue(Kind.BULK, text, null, null);
        }

        static RespValue nullBulk() {
            return new RespValue(Kind.BULK, null, null, null);
        }

        static RespValue array(List<RespValue> items) {
            return new RespValue(Kind.ARRAY, null, null, items);
        }
    }

    public static final class PeerCodec {
        static RespValue send(String address, List<String> command) throws IOException {
            String[] parts = splitAddress(address);
            try (Socket socket = new Socket()) {
                socket.connect(new InetSocketAddress(parts[0], Integer.parseInt(parts[1])), SOCKET_TIMEOUT_MS);
                try (InputStream in = new BufferedInputStream(socket.getInputStream());
                     OutputStream out = new BufferedOutputStream(socket.getOutputStream())) {
                    writeCommand(out, command);
                    out.flush();
                    return readResponse(in);
                }
            }
        }

        private static void writeCommand(OutputStream out, List<String> parts) throws IOException {
            out.write(("*" + parts.size() + "\r\n").getBytes(StandardCharsets.UTF_8));
            for (String part : parts) {
                byte[] bytes = part.getBytes(StandardCharsets.UTF_8);
                out.write(("$" + bytes.length + "\r\n").getBytes(StandardCharsets.UTF_8));
                out.write(bytes);
                out.write("\r\n".getBytes(StandardCharsets.UTF_8));
            }
        }

        private static RespValue readResponse(InputStream in) throws IOException {
            int first = in.read();
            if (first == -1) {
                throw new EOFException("Unexpected end of stream");
            }
            return switch ((char) first) {
                case '+' -> RespValue.simple(readLine(in));
                case '-' -> RespValue.error(readLine(in));
                case ':' -> RespValue.integer(Long.parseLong(readLine(in)));
                case '$' -> {
                    int length = Integer.parseInt(readLine(in));
                    if (length < 0) {
                        yield RespValue.nullBulk();
                    }
                    byte[] data = in.readNBytes(length);
                    expectCrlf(in);
                    yield RespValue.bulk(new String(data, StandardCharsets.UTF_8));
                }
                case '*' -> {
                    int count = Integer.parseInt(readLine(in));
                    List<RespValue> items = new ArrayList<>(count);
                    for (int i = 0; i < count; i++) {
                        items.add(readResponse(in));
                    }
                    yield RespValue.array(items);
                }
                default -> throw new IOException("Unknown RESP type: " + (char) first);
            };
        }

        private static String readLine(InputStream in) throws IOException {
            StringBuilder builder = new StringBuilder();
            while (true) {
                int ch = in.read();
                if (ch == -1) {
                    throw new EOFException("Unexpected end of stream");
                }
                if (ch == '\r') {
                    int next = in.read();
                    if (next != '\n') {
                        throw new IOException("Expected LF after CR");
                    }
                    return builder.toString();
                }
                builder.append((char) ch);
            }
        }

        private static void expectCrlf(InputStream in) throws IOException {
            int cr = in.read();
            int lf = in.read();
            if (cr != '\r' || lf != '\n') {
                throw new IOException("Expected CRLF");
            }
        }

        private static String[] splitAddress(String address) throws IOException {
            int index = address.lastIndexOf(':');
            if (index <= 0 || index == address.length() - 1) {
                throw new IOException("Invalid node address: " + address);
            }
            return new String[] { address.substring(0, index), address.substring(index + 1) };
        }
    }

}
