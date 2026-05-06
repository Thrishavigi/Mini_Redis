import java.io.*;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.*;

public class BroadTest {
    public static void main(String[] args) throws Exception {
        System.out.println("Starting broad tests against 127.0.0.1:6379");
        try (TestConn conn = new TestConn("127.0.0.1", 6379)) {
            conn.auth("testuser");
            expiryTest(conn);
            heavyLoadTest(conn);
        }
        System.out.println("Tests complete.");
    }

    static void expiryTest(TestConn conn) throws Exception {
        System.out.println("Running expiry test...");
        String key = "expiry_key" + System.currentTimeMillis()%1000;
        conn.send(List.of("SET", key, "v1", "EX", "2"));
        String r1 = conn.readResp();
        System.out.println("SET -> " + r1);
        conn.send(List.of("GET", key));
        System.out.println("GET immediate -> " + conn.readResp());
        conn.send(List.of("TTL", key));
        System.out.println("TTL -> " + conn.readResp());
        Thread.sleep(3000);
        conn.send(List.of("GET", key));
        System.out.println("GET after expiry -> " + conn.readResp());
    }

    static void heavyLoadTest(TestConn conn) throws Exception {
        System.out.println("Running heavy-load test (concurrent sets/gets)...");
        int threads = 20;
        int opsPerThread = 200;
        ExecutorService ex = Executors.newFixedThreadPool(threads);
        CountDownLatch latch = new CountDownLatch(threads);
        for (int t=0;t<threads;t++) {
            final int id = t;
            ex.submit(() -> {
                try (TestConn c = new TestConn("127.0.0.1", 6379)) {
                    c.auth("user"+id);
                    for (int i=0;i<opsPerThread;i++) {
                        String k = "hot"+id+"_"+i;
                        c.send(List.of("SET", k, "val"+i));
                        String s = c.readResp();
                        if (s.startsWith("ERR")) System.err.println("SET err: " + s);
                        c.send(List.of("GET", k));
                        String g = c.readResp();
                        if (g == null) System.err.println("GET null for " + k);
                    }
                } catch (Exception e) {
                    System.err.println("Worker " + id + " failed: " + e.getMessage());
                } finally {
                    latch.countDown();
                }
            });
        }
        latch.await();
        ex.shutdownNow();
        System.out.println("Heavy-load test complete.");
    }

    // Helper connection class
    static class TestConn implements AutoCloseable {
        private final Socket s;
        private final InputStream in;
        private final OutputStream out;
        TestConn(String host, int port) throws IOException {s=new Socket(host, port); in=s.getInputStream(); out=s.getOutputStream();}
        void auth(String user) throws IOException { send(List.of("AUTH", user)); String r = readResp(); /*System.out.println("AUTH->"+r);*/ }
        void send(List<String> parts) throws IOException {
            out.write(('*'+Integer.toString(parts.size())+"\r\n").getBytes(StandardCharsets.UTF_8));
            for (String p: parts) {
                byte[] b = p.getBytes(StandardCharsets.UTF_8);
                out.write(('$'+Integer.toString(b.length)+"\r\n").getBytes(StandardCharsets.UTF_8));
                out.write(b);
                out.write("\r\n".getBytes(StandardCharsets.UTF_8));
            }
            out.flush();
        }
        String readResp() throws IOException {
            int t = in.read(); if (t==-1) return null; char c=(char)t; String line=readLine(in);
            if (c=='+') return line; if (c=='-') return "ERR: "+line; if (c==':') return line;
            if (c=='$') { int len=Integer.parseInt(line); if (len<0) return null; byte[] b=in.readNBytes(len); expectCrlf(in); return new String(b, StandardCharsets.UTF_8);} 
            if (c=='*') { int n=Integer.parseInt(line); StringBuilder sb=new StringBuilder(); for (int i=0;i<n;i++) sb.append(readResp()).append('\n'); return sb.toString(); }
            return line;
        }
        static String readLine(InputStream in) throws IOException { StringBuilder sb=new StringBuilder(); while(true){ int ch=in.read(); if (ch==-1) throw new EOFException(); if (ch=='\r'){ int lf=in.read(); if (lf!='\n') throw new IOException("Expected LF"); return sb.toString(); } sb.append((char)ch);} }
        static void expectCrlf(InputStream in) throws IOException{ int cr=in.read(); int lf=in.read(); if (cr!='\r' || lf!='\n') throw new IOException("Expected CRLF"); }
        public void close() { try{s.close();}catch(Exception ignored){} }
    }
}
