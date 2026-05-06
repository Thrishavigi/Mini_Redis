package com.example.miniredis;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.NavigableMap;
import java.util.TreeMap;

final class ConsistentHashRing {
    private static final int VIRTUAL_NODE_COUNT = 64;
    private final NavigableMap<Long, Node> ring = new TreeMap<>();

    synchronized void addNode(Node node) {
        for (int i = 0; i < VIRTUAL_NODE_COUNT; i++) {
            ring.put(hash(node.id() + "#" + i), node);
        }
    }

    synchronized Node removeNode(String nodeId) {
        List<Long> toRemove = new ArrayList<>();
        Node removed = null;
        for (var entry : ring.entrySet()) {
            if (entry.getValue().id().equals(nodeId)) {
                removed = entry.getValue();
                toRemove.add(entry.getKey());
            }
        }
        for (Long key : toRemove) {
            ring.remove(key);
        }
        return removed;
    }

    synchronized Node getNodeForKey(String key) {
        List<Node> nodes = nodesForKey(key);
        return nodes.isEmpty() ? null : nodes.get(0);
    }

    synchronized List<Node> nodesForKey(String key) {
        if (ring.isEmpty()) {
            return List.of();
        }

        long hash = hash(key);
        LinkedHashSet<String> seen = new LinkedHashSet<>();
        List<Node> ordered = new ArrayList<>();

        for (var entry : ring.tailMap(hash, true).entrySet()) {
            Node node = entry.getValue();
            if (seen.add(node.id())) {
                ordered.add(node);
            }
        }
        for (var entry : ring.headMap(hash, false).entrySet()) {
            Node node = entry.getValue();
            if (seen.add(node.id())) {
                ordered.add(node);
            }
        }
        return Collections.unmodifiableList(ordered);
    }

    synchronized List<Node> nodes() {
        LinkedHashSet<String> seen = new LinkedHashSet<>();
        List<Node> nodes = new ArrayList<>();
        for (Node node : ring.values()) {
            if (seen.add(node.id())) {
                nodes.add(node);
            }
        }
        nodes.sort((left, right) -> left.id().compareTo(right.id()));
        return Collections.unmodifiableList(nodes);
    }

    synchronized boolean containsNode(String nodeId) {
        for (Node node : ring.values()) {
            if (node.id().equals(nodeId)) {
                return true;
            }
        }
        return false;
    }

    synchronized int nodeCount() {
        return nodes().size();
    }

    private static long hash(String value) {
        long hash = 1469598103934665603L;
        for (int i = 0; i < value.length(); i++) {
            hash ^= value.charAt(i);
            hash *= 1099511628211L;
        }
        return hash & Long.MAX_VALUE;
    }
}
