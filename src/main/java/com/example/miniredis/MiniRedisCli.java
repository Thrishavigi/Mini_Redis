package com.example.miniredis;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Scanner;

public final class MiniRedisCli {
    private static final String DEFAULT_HOST = "127.0.0.1";
    private static final int DEFAULT_PORT = 6379;

    public static void main(String[] args) throws IOException {
        String host = args.length > 0 ? args[0] : DEFAULT_HOST;
        int port = args.length > 1 ? Integer.parseInt(args[1]) : DEFAULT_PORT;

        try (Socket socket = new Socket(host, port);
             InputStream in = new BufferedInputStream(socket.getInputStream());
             OutputStream out = new BufferedOutputStream(socket.getOutputStream());
             Scanner scanner = new Scanner(System.in)) {

            System.out.println("Connected to MiniRedis at " + host + ":" + port);
            System.out.println("Type commands (e.g., PING, SET key value, GET key)");
            System.out.println("Start with AUTH <username> so each terminal gets its own private data.");
            System.out.println("Type QUIT to exit\n");

            while (true) {
                System.out.print(host + ":" + port + "> ");
                String line = scanner.nextLine().trim();

                if (line.isEmpty()) {
                    continue;
                }

                if ("QUIT".equalsIgnoreCase(line)) {
                    break;
                }

                // Parse the command line into parts
                List<String> parts = parseCommand(line);

                // Send as RESP command
                sendCommand(out, parts);

                // Read and display the response
                String response = readResponse(in);
                System.out.println(response);
            }

            System.out.println("Goodbye!");
        } catch (IOException e) {
            System.err.println("Error: " + e.getMessage());
            System.exit(1);
        }
    }

    private static List<String> parseCommand(String line) {
        List<String> parts = new ArrayList<>();
        StringBuilder current = new StringBuilder();
        boolean inQuotes = false;

        for (int i = 0; i < line.length(); i++) {
            char ch = line.charAt(i);

            if (ch == '"') {
                inQuotes = !inQuotes;
            } else if (ch == ' ' && !inQuotes) {
                if (current.length() > 0) {
                    parts.add(current.toString());
                    current = new StringBuilder();
                }
            } else {
                current.append(ch);
            }
        }

        if (current.length() > 0) {
            parts.add(current.toString());
        }

        return parts;
    }

    private static void sendCommand(OutputStream out, List<String> parts) throws IOException {
        // RESP array format: *<count>\r\n$<len>\r\n<data>\r\n...
        String command = "*" + parts.size() + "\r\n";
        for (String part : parts) {
            byte[] bytes = part.getBytes(StandardCharsets.UTF_8);
            command += "$" + bytes.length + "\r\n" + part + "\r\n";
        }
        out.write(command.getBytes(StandardCharsets.UTF_8));
        out.flush();
    }

    private static String readResponse(InputStream in) throws IOException {
        int first = in.read();
        if (first == -1) {
            return "(connection closed)";
        }

        switch ((char) first) {
            case '+' -> {
                // Simple string
                return readLine(in);
            }
            case '-' -> {
                // Error
                return "ERR: " + readLine(in);
            }
            case ':' -> {
                // Integer
                return readLine(in);
            }
            case '$' -> {
                // Bulk string
                int len = Integer.parseInt(readLine(in));
                if (len < 0) {
                    return "(nil)";
                }
                byte[] data = in.readNBytes(len);
                expectCrlf(in);
                return new String(data, StandardCharsets.UTF_8);
            }
            case '*' -> {
                // Array
                int count = Integer.parseInt(readLine(in));
                if (count < 0) {
                    return "(empty array)";
                }
                StringBuilder result = new StringBuilder();
                for (int i = 0; i < count; i++) {
                    if (i > 0) {
                        result.append("\n");
                    }
                    result.append((i + 1)).append(") ").append(readResponse(in));
                }
                return result.toString();
            }
            default -> {
                return "(unknown response type: " + (char) first + ")";
            }
        }
    }

    private static String readLine(InputStream in) throws IOException {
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

    private static void expectCrlf(InputStream in) throws IOException {
        int cr = in.read();
        int lf = in.read();
        if (cr != '\r' || lf != '\n') {
            throw new IOException("Expected CRLF");
        }
    }
}
