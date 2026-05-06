package com.example.miniredis;

final class Node {
    private final String id;
    private final String address;

    Node(String id, String address) {
        this.id = id;
        this.address = address;
    }

    String id() {
        return id;
    }

    String address() {
        return address;
    }

    @Override
    public String toString() {
        return id + "@" + address;
    }
}
