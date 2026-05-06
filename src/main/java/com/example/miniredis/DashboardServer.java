package com.example.miniredis;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import com.sun.net.httpserver.HttpServer;
import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpExchange;

/**
 * Minimal dashboard to show metrics.
 */
public class DashboardServer {
    public static void start(FaultTolerantMiniRedisEngine engine, int port) throws IOException {
        HttpServer server = HttpServer.create(new InetSocketAddress(port), 0);
        server.createContext("/metrics", new MetricsHandler(engine));
        server.setExecutor(null);
        server.start();
        System.out.println("Dashboard running at http://localhost:" + port + "/metrics");
    }

    static class MetricsHandler implements HttpHandler {
        private final FaultTolerantMiniRedisEngine engine;
        MetricsHandler(FaultTolerantMiniRedisEngine engine) { this.engine = engine; }
        @Override
        public void handle(HttpExchange exchange) throws IOException {
            String response = engine.getMetrics();
            exchange.sendResponseHeaders(200, response.length());
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(response.getBytes());
            }
        }
    }
}
