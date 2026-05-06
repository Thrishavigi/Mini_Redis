package com.example.miniredis;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.File;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;

final class PersistenceManager {
    private static final String RDB_FILE = "dump.rdb";
    private static final String AOF_FILE = "appendonly.aof";
    private static final int RDB_VERSION = 1;

    private final File rdbFile;
    private final File aofFile;
    private final BufferedOutputStream aofWriter;

    PersistenceManager(String dataDir) throws IOException {
        File dir = new File(dataDir);
        if (!dir.exists()) {
            dir.mkdirs();
        }
        rdbFile = new File(dir, RDB_FILE);
        aofFile = new File(dir, AOF_FILE);
        aofWriter = new BufferedOutputStream(new FileOutputStream(aofFile, true), 8192);
    }

    void loadState(ConcurrentHashMap<String, ConcurrentHashMap<String, Entry>> localUserStores) throws IOException {
        if (aofFile.exists() && aofFile.length() > 0) {
            loadAOF(localUserStores);
        } else if (rdbFile.exists()) {
            loadRDB(localUserStores);
        }
    }

    void appendCommand(String user, String command, List<String> args) throws IOException {
        List<String> parts = new ArrayList<>(args.size() + 2);
        parts.add(command);
        parts.addAll(args);
        writeRespCommand(aofWriter, user, parts);
        aofWriter.flush();
    }

    void saveRDB(ConcurrentHashMap<String, ConcurrentHashMap<String, Entry>> localUserStores) throws IOException {
        try (DataOutputStream out = new DataOutputStream(new BufferedOutputStream(new FileOutputStream(rdbFile)))) {
            out.writeInt(RDB_VERSION);
            out.writeLong(System.currentTimeMillis());
            out.writeInt(localUserStores.size());

            for (var userEntry : localUserStores.entrySet()) {
                String user = userEntry.getKey();
                ConcurrentHashMap<String, Entry> userStore = userEntry.getValue();

                out.writeUTF(user);
                out.writeInt(userStore.size());

                for (var keyEntry : userStore.entrySet()) {
                    String key = keyEntry.getKey();
                    Entry entry = keyEntry.getValue();

                    byte[] keyBytes = key.getBytes(StandardCharsets.UTF_8);
                    byte[] valueBytes = entry.value.getBytes(StandardCharsets.UTF_8);

                    out.writeInt(keyBytes.length);
                    out.write(keyBytes);
                    out.writeInt(valueBytes.length);
                    out.write(valueBytes);
                    out.writeLong(entry.expireAtMillis);
                }
            }
        }
    }

    void close() throws IOException {
        if (aofWriter != null) {
            aofWriter.close();
        }
    }

    private void loadRDB(ConcurrentHashMap<String, ConcurrentHashMap<String, Entry>> localUserStores) throws IOException {
        try (DataInputStream in = new DataInputStream(new BufferedInputStream(new FileInputStream(rdbFile)))) {
            int version = in.readInt();
            if (version != RDB_VERSION) {
                throw new IOException("Unsupported RDB version: " + version);
            }

            long timestamp = in.readLong();
            int userCount = in.readInt();

            for (int i = 0; i < userCount; i++) {
                String user = in.readUTF();
                int keyCount = in.readInt();

                ConcurrentHashMap<String, Entry> userStore = localUserStores.computeIfAbsent(user, ignored -> new ConcurrentHashMap<>());

                for (int j = 0; j < keyCount; j++) {
                    int keyLen = in.readInt();
                    byte[] keyBytes = new byte[keyLen];
                    in.readFully(keyBytes);
                    String key = new String(keyBytes, StandardCharsets.UTF_8);

                    int valueLen = in.readInt();
                    byte[] valueBytes = new byte[valueLen];
                    in.readFully(valueBytes);
                    String value = new String(valueBytes, StandardCharsets.UTF_8);

                    long expireAt = in.readLong();

                    if (expireAt < 0 || expireAt > System.currentTimeMillis()) {
                        userStore.put(key, new Entry(value, expireAt));
                    }
                }
            }
        }
    }

    private void loadAOF(ConcurrentHashMap<String, ConcurrentHashMap<String, Entry>> localUserStores) throws IOException {
        try (FileInputStream fis = new FileInputStream(aofFile);
             BufferedInputStream bis = new BufferedInputStream(fis)) {

            while (bis.available() > 0) {
                int marker = bis.read();
                if (marker == -1) break;

                if (marker != '*') {
                    throw new IOException("Expected RESP array marker");
                }

                String countLine = readLine(bis);
                int count = Integer.parseInt(countLine);

                List<String> parts = new ArrayList<>(count);
                for (int i = 0; i < count; i++) {
                    int bulkMarker = bis.read();
                    if (bulkMarker != '$') {
                        throw new IOException("Expected RESP bulk string marker");
                    }
                    String lenLine = readLine(bis);
                    int len = Integer.parseInt(lenLine);
                    if (len < 0) {
                        parts.add(null);
                        continue;
                    }

                    byte[] data = bis.readNBytes(len);
                    expectCrlf(bis);
                    parts.add(new String(data, StandardCharsets.UTF_8));
                }

                if (parts.size() < 2) {
                    continue;
                }

                String user = parts.get(0);
                String command = parts.get(1).toUpperCase();

                if ("SYNCSET".equals(command)) {
                    if (parts.size() >= 5) {
                        String key = parts.get(2);
                        String value = parts.get(3);
                        long expireAt = Long.parseLong(parts.get(4));
                        if (expireAt < 0 || expireAt > System.currentTimeMillis()) {
                            ConcurrentHashMap<String, Entry> userStore = localUserStores.computeIfAbsent(user, ignored -> new ConcurrentHashMap<>());
                            userStore.put(key, new Entry(value, expireAt));
                        }
                    }
                } else if ("SYNCDEL".equals(command)) {
                    if (parts.size() >= 3) {
                        String key = parts.get(2);
                        ConcurrentHashMap<String, Entry> userStore = localUserStores.get(user);
                        if (userStore != null) {
                            userStore.remove(key);
                        }
                    }
                } else if ("SYNCEXPIRE".equals(command)) {
                    if (parts.size() >= 4) {
                        String key = parts.get(2);
                        long expireAt = Long.parseLong(parts.get(3));
                        ConcurrentHashMap<String, Entry> userStore = localUserStores.get(user);
                        if (userStore != null) {
                            userStore.computeIfPresent(key, (ignored, current) -> current.withExpireAt(expireAt));
                        }
                    }
                } else if ("SYNCFLUSHALL".equals(command)) {
                    localUserStores.remove(user);
                }
            }
        }
    }

    private static void writeRespCommand(BufferedOutputStream out, String user, List<String> parts) throws IOException {
        List<String> fullParts = new ArrayList<>(parts.size() + 1);
        fullParts.add(user);
        fullParts.addAll(parts);

        out.write(("*" + fullParts.size() + "\r\n").getBytes(StandardCharsets.UTF_8));
        for (String part : fullParts) {
            byte[] bytes = part.getBytes(StandardCharsets.UTF_8);
            out.write(("$" + bytes.length + "\r\n").getBytes(StandardCharsets.UTF_8));
            out.write(bytes);
            out.write("\r\n".getBytes(StandardCharsets.UTF_8));
        }
    }

    private static String readLine(BufferedInputStream in) throws IOException {
        StringBuilder builder = new StringBuilder();
        while (true) {
            int ch = in.read();
            if (ch == -1) {
                throw new IOException("Unexpected end of stream");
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

    private static void expectCrlf(BufferedInputStream in) throws IOException {
        int cr = in.read();
        int lf = in.read();
        if (cr != '\r' || lf != '\n') {
            throw new IOException("Expected CRLF");
        }
    }
}
