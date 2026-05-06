import java.io.*;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.List;

public class TestClient {
    public static void main(String[] args) throws Exception {
        try (Socket s = new Socket("127.0.0.1", 6379)) {
            InputStream in = s.getInputStream();
            OutputStream out = s.getOutputStream();
            send(out, List.of("AUTH", "testuser"));
            System.out.println(readResp(in));
            send(out, List.of("SET", "cli_test", "hello"));
            System.out.println(readResp(in));
            send(out, List.of("GET", "cli_test"));
            System.out.println(readResp(in));
            send(out, List.of("DEL", "cli_test"));
            System.out.println(readResp(in));
        }
    }

    static void send(OutputStream out, List<String> parts) throws IOException {
        out.write(('*' + Integer.toString(parts.size()) + "\r\n").getBytes(StandardCharsets.UTF_8));
        for (String p : parts) {
            byte[] b = p.getBytes(StandardCharsets.UTF_8);
            out.write(('$' + Integer.toString(b.length) + "\r\n").getBytes(StandardCharsets.UTF_8));
            out.write(b);
            out.write("\r\n".getBytes(StandardCharsets.UTF_8));
        }
        out.flush();
    }

    static String readResp(InputStream in) throws IOException {
        int t = in.read();
        if (t == -1) return null;
        char c = (char)t;
        String line = readLine(in);
        if (c == '+') return line;
        if (c == '-') return "ERR: " + line;
        if (c == ':') return line;
        if (c == '$') {
            int len = Integer.parseInt(line);
            if (len < 0) return null;
            byte[] b = in.readNBytes(len);
            expectCrlf(in);
            return new String(b, StandardCharsets.UTF_8);
        }
        if (c == '*') {
            int n = Integer.parseInt(line);
            StringBuilder sb = new StringBuilder();
            for (int i=0;i<n;i++) {
                sb.append(readResp(in)).append("\n");
            }
            return sb.toString();
        }
        return line;
    }

    static String readLine(InputStream in) throws IOException {
        StringBuilder sb = new StringBuilder();
        while (true) {
            int ch = in.read();
            if (ch == -1) throw new EOFException();
            if (ch == '\r') {
                int lf = in.read();
                if (lf != '\n') throw new IOException("Expected LF");
                return sb.toString();
            }
            sb.append((char)ch);
        }
    }

    static void expectCrlf(InputStream in) throws IOException {
        int cr = in.read();
        int lf = in.read();
        if (cr != '\r' || lf != '\n') throw new IOException("Expected CRLF");
    }
}
