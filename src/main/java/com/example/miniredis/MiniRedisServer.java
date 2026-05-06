package com.example.miniredis;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import com.example.miniredis.DashboardServer;

public final class MiniRedisServer {
    private static final int DEFAULT_PORT = 6379;
    private FaultTolerantMiniRedisEngine engine;
    private PersistenceManager persistence;
    private final AtomicBoolean running = new AtomicBoolean(true);

    public static void main(String[] args) throws Exception {
        int port = args.length > 0 ? Integer.parseInt(args[0]) : DEFAULT_PORT;
        String clusterSpec = args.length > 1 ? args[1] : null;
        new MiniRedisServer().start(port, clusterSpec);
    }

    public void start(int port, String clusterSpec) throws IOException {
        Node localNode = new Node("127.0.0.1:" + port, "127.0.0.1:" + port);
        List<Node> clusterNodes = parseClusterNodes(clusterSpec, localNode);
        
        // Initialize persistence
        String dataDir = "data";
        persistence = new PersistenceManager(dataDir);
        
        engine = new FaultTolerantMiniRedisEngine(localNode, clusterNodes, persistence);

        // Start dashboard server on port 8080
        try {
            DashboardServer.start(engine, 8080);
        } catch (Exception e) {
            System.err.println("Warning: Failed to start dashboard: " + e.getMessage());
        }
        
        // Load persisted state
        try {
            persistence.loadState(engine.getLocalUserStores());
            System.out.println("Loaded persisted data");
        } catch (IOException e) {
            System.err.println("Warning: Failed to load persisted state: " + e.getMessage());
        }

        ExecutorService pool = Executors.newCachedThreadPool();
        ScheduledExecutorService cleanupExecutor = Executors.newSingleThreadScheduledExecutor();
        cleanupExecutor.scheduleAtFixedRate(engine::cleanupExpiredEntries, 1, 1, TimeUnit.SECONDS);
        
        // Schedule periodic RDB saves (every 10 seconds)
        cleanupExecutor.scheduleAtFixedRate(() -> {
            try {
                persistence.saveRDB(engine.getLocalUserStores());
            } catch (IOException e) {
                System.err.println("Warning: Failed to save RDB: " + e.getMessage());
            }
        }, 10, 10, TimeUnit.SECONDS);

        // Schedule periodic benchmark/metrics reporting (every 10 seconds)
        cleanupExecutor.scheduleAtFixedRate(() -> {
            try {
                String metrics = engine.getMetrics();
                System.out.println("--- BENCHMARK ---\n" + metrics);
            } catch (Exception e) {
                System.err.println("Warning: Failed to print metrics: " + e.getMessage());
            }
        }, 10, 10, TimeUnit.SECONDS);

        try (ServerSocket serverSocket = new ServerSocket(port)) {
            System.out.println("MiniRedis listening on port " + port + " as node " + localNode);
            while (running.get()) {
                Socket socket = serverSocket.accept();
                pool.submit(() -> handleClient(socket));
            }
        } finally {
            cleanupExecutor.shutdownNow();
            pool.shutdownNow();
            try {
                persistence.close();
            } catch (IOException e) {
                System.err.println("Warning: Failed to close persistence: " + e.getMessage());
            }
        }
    }

    private void handleClient(Socket socket) {
        String currentUser = null;
        try (Socket client = socket;
             InputStream in = new BufferedInputStream(client.getInputStream());
             OutputStream out = new BufferedOutputStream(client.getOutputStream())) {
            while (running.get() && !client.isClosed()) {
                List<String> command = Resp.readCommand(in);
                if (command == null || command.isEmpty()) {
                    break;
                }
                String commandName = command.get(0).toUpperCase(Locale.ROOT);
                if ("AUTH".equals(commandName)) {
                    try {
                        currentUser = engine.authenticate(command);
                        Resp.writeResponse(out, FaultTolerantMiniRedisEngine.RespValue.simple("OK"));
                    } catch (IllegalArgumentException e) {
                        Resp.writeResponse(out, FaultTolerantMiniRedisEngine.RespValue.error(e.getMessage()));
                    }
                    out.flush();
                    continue;
                }
                try {
                    Resp.writeResponse(out, engine.execute(command, currentUser));
                } catch (IllegalArgumentException | IllegalStateException e) {
                    Resp.writeResponse(out, FaultTolerantMiniRedisEngine.RespValue.error(e.getMessage()));
                }
                out.flush();
                if ("QUIT".equalsIgnoreCase(commandName)) {
                    break;
                }
            }
        } catch (EOFException ignored) {
            // client disconnected
        } catch (IOException ignored) {
            // connection error; close the socket quietly
        }
    }

    private static List<Node> parseClusterNodes(String clusterSpec, Node localNode) {
        List<Node> nodes = new ArrayList<>();
        if (clusterSpec != null && !clusterSpec.isBlank()) {
            for (String rawAddress : clusterSpec.split(",")) {
                String address = rawAddress.trim();
                if (!address.isEmpty()) {
                    nodes.add(new Node(address, address));
                }
            }
        }
        boolean localPresent = false;
        for (Node node : nodes) {
            if (node.id().equals(localNode.id())) {
                localPresent = true;
                break;
            }
        }
        if (!localPresent) {
            nodes.add(localNode);
        }
        return nodes;
    }

    private static final class Resp {
        static void writeResponse(OutputStream out, FaultTolerantMiniRedisEngine.RespValue value) throws IOException {
            switch (value.kind) {
                case SIMPLE -> out.write(("+" + value.text + "\r\n").getBytes(StandardCharsets.UTF_8));
                case ERROR -> out.write(("-" + value.text + "\r\n").getBytes(StandardCharsets.UTF_8));
                case INTEGER -> out.write((":" + value.number + "\r\n").getBytes(StandardCharsets.UTF_8));
                case BULK -> {
                    if (value.text == null) {
                        out.write("$-1\r\n".getBytes(StandardCharsets.UTF_8));
                    } else {
                        byte[] bytes = value.text.getBytes(StandardCharsets.UTF_8);
                        out.write(("$" + bytes.length + "\r\n").getBytes(StandardCharsets.UTF_8));
                        out.write(bytes);
                        out.write("\r\n".getBytes(StandardCharsets.UTF_8));
                    }
                }
                case ARRAY -> {
                    List<FaultTolerantMiniRedisEngine.RespValue> items = value.items;
                    out.write(("*" + items.size() + "\r\n").getBytes(StandardCharsets.UTF_8));
                    for (FaultTolerantMiniRedisEngine.RespValue item : items) {
                        writeResponse(out, item);
                    }
                }
            }
        }

        static List<String> readCommand(InputStream in) throws IOException {
            int prefix = in.read();
            if (prefix == -1) {
                return null;
            }
            if (prefix != '*') {
                throw new IOException("Expected RESP array");
            }
            int count = Integer.parseInt(readLine(in));
            List<String> parts = new ArrayList<>(count);
            for (int i = 0; i < count; i++) {
                int bulkPrefix = in.read();
                if (bulkPrefix == -1) {
                    return null;
                }
                if (bulkPrefix != '$') {
                    throw new IOException("Expected RESP bulk string");
                }
                int length = Integer.parseInt(readLine(in));
                if (length < 0) {
                    parts.add(null);
                    continue;
                }
                byte[] data = in.readNBytes(length);
                if (data.length != length) {
                    throw new EOFException("Unexpected end of stream");
                }
                expectCrlf(in);
                parts.add(new String(data, StandardCharsets.UTF_8));
            }
            return parts;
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
    }
}
