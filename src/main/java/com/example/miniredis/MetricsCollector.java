package com.example.miniredis;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Tracks metrics for cache performance: requests, hits, misses, and latency.
 */
final class MetricsCollector {
    private final long startTimeMillis = System.currentTimeMillis();
    
    // Global metrics
    private final AtomicLong totalRequests = new AtomicLong(0);
    private final AtomicLong cacheHits = new AtomicLong(0);
    private final AtomicLong cacheMisses = new AtomicLong(0);
    private final AtomicLong totalLatencyMillis = new AtomicLong(0);
    
    // Per-command metrics
    private final ConcurrentHashMap<String, CommandMetrics> commandMetrics = new ConcurrentHashMap<>();
    
    private static final class CommandMetrics {
        final AtomicLong count = new AtomicLong(0);
        final AtomicLong totalLatency = new AtomicLong(0);
        final AtomicLong minLatency = new AtomicLong(Long.MAX_VALUE);
        final AtomicLong maxLatency = new AtomicLong(0);
    }
    
    /**
     * Record a cache hit with latency in milliseconds.
     */
    void recordHit(String command, long latencyMillis) {
        totalRequests.incrementAndGet();
        cacheHits.incrementAndGet();
        totalLatencyMillis.addAndGet(latencyMillis);
        recordCommandMetric(command, latencyMillis);
    }
    
    /**
     * Record a cache miss with latency in milliseconds.
     */
    void recordMiss(String command, long latencyMillis) {
        totalRequests.incrementAndGet();
        cacheMisses.incrementAndGet();
        totalLatencyMillis.addAndGet(latencyMillis);
        recordCommandMetric(command, latencyMillis);
    }
    
    /**
     * Record other operations (non-cache-relevant) with latency.
     */
    void recordCommand(String command, long latencyMillis) {
        totalRequests.incrementAndGet();
        totalLatencyMillis.addAndGet(latencyMillis);
        recordCommandMetric(command, latencyMillis);
    }
    
    private void recordCommandMetric(String command, long latencyMillis) {
        CommandMetrics cm = commandMetrics.computeIfAbsent(command, _ -> new CommandMetrics());
        cm.count.incrementAndGet();
        cm.totalLatency.addAndGet(latencyMillis);
        cm.minLatency.getAndUpdate(current -> Math.min(current, latencyMillis));
        cm.maxLatency.getAndUpdate(current -> Math.max(current, latencyMillis));
    }
    
    /**
     * Get current metrics as a formatted string.
     */
    String getMetricsString() {
        long totalReqs = totalRequests.get();
        long upTimeSeconds = (System.currentTimeMillis() - startTimeMillis) / 1000;
        upTimeSeconds = Math.max(1, upTimeSeconds); // Avoid division by zero
        
        double requestsPerSec = (double) totalReqs / upTimeSeconds;
        double avgLatency = totalReqs > 0 ? (double) totalLatencyMillis.get() / totalReqs : 0;
        double hitRate = totalReqs > 0 ? (double) cacheHits.get() / totalReqs * 100 : 0;
        
        StringBuilder sb = new StringBuilder();
        sb.append("# Metrics\n");
        sb.append("total_requests:").append(totalReqs).append("\n");
        sb.append("requests_per_sec:").append(String.format("%.2f", requestsPerSec)).append("\n");
        sb.append("cache_hits:").append(cacheHits.get()).append("\n");
        sb.append("cache_misses:").append(cacheMisses.get()).append("\n");
        sb.append("hit_rate_percent:").append(String.format("%.2f", hitRate)).append("\n");
        sb.append("avg_latency_ms:").append(String.format("%.2f", avgLatency)).append("\n");
        sb.append("uptime_seconds:").append(upTimeSeconds).append("\n");
        
        sb.append("\n# Command Latencies\n");
        commandMetrics.forEach((cmd, metrics) -> {
            long count = metrics.count.get();
            double avg = (double) metrics.totalLatency.get() / count;
            long min = metrics.minLatency.get();
            long max = metrics.maxLatency.get();
            sb.append(cmd).append(": count=").append(count)
              .append(" avg=").append(String.format("%.2f", avg)).append("ms")
              .append(" min=").append(min).append("ms")
              .append(" max=").append(max).append("ms").append("\n");
        });
        
        return sb.toString();
    }
}
