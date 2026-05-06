package com.example.miniredis;

public class Entry {
    public final String value;
    public final long expireAtMillis;
    public volatile long lastAccessTimeMillis;

    public Entry(String value, long expireAtMillis) {
        this.value = value;
        this.expireAtMillis = expireAtMillis;
        this.lastAccessTimeMillis = System.currentTimeMillis();
    }

    public boolean isExpired() {
        return expireAtMillis >= 0 && System.currentTimeMillis() > expireAtMillis;
    }

    public Entry withExpireAt(long expireAt) {
        Entry e = new Entry(value, expireAt);
        e.lastAccessTimeMillis = this.lastAccessTimeMillis;
        return e;
    }

    public void updateAccessTime() {
        this.lastAccessTimeMillis = System.currentTimeMillis();
    }
}
