package com.phantan.client_proxy;

import com.google.gson.Gson;
import com.phantan.common.KeyValueRecord;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * [MODULE BẠN 3 PHỤ TRÁCH]
 * ProxyDemoApp - Chạy 4 tình huống kiểm chứng cho SmartClientProxy:
 *   TH1. Local Cache Hit
 *   TH2. Read-Your-Writes Violation & Fallback
 *   TH3. Monotonic Reads Violation & Fallback
 *   TH4. Automatic Failover on Timeout/Crash
 *
 * Mặc định dùng 3 node giả lập trong cùng tiến trình (cổng 18001-18003) để kết quả xác định và
 * không phụ thuộc tiến độ của Bạn 1, Bạn 2. Chạy với tham số "live" để thử nhanh trên cụm thật 8001-8003.
 */
public class ProxyDemoApp {

    // ---------------------------------------------------------------- Node giả lập
    static class DemoNode {
        final HttpServer server;
        final String url;
        final Map<String, KeyValueRecord> data = new ConcurrentHashMap<>();
        final AtomicInteger getCount = new AtomicInteger();
        final AtomicLong versionCounter = new AtomicLong();
        volatile long delayMs = 0;
        final Gson gson = new Gson();

        DemoNode(int port) throws IOException {
            url = "http://localhost:" + port;
            server = HttpServer.create(new InetSocketAddress(port), 0);
            server.setExecutor(Executors.newCachedThreadPool());
            server.createContext("/api/get", this::handleGet);
            server.createContext("/api/put", this::handlePut);
            server.createContext("/api/delete", this::handleDelete);
            server.start();
        }

        void seed(String key, long version, String value) {
            data.put(key, new KeyValueRecord(key, value, version));
            versionCounter.accumulateAndGet(version, Math::max);
        }

        void stop() { server.stop(0); }

        private void handleGet(HttpExchange ex) throws IOException {
            getCount.incrementAndGet();
            if (delayMs > 0) {
                try { Thread.sleep(delayMs); } catch (InterruptedException ignored) {}
            }
            String q = ex.getRequestURI().getQuery();
            String key = URLDecoder.decode(q.substring(q.indexOf('=') + 1), StandardCharsets.UTF_8);
            KeyValueRecord r = data.get(key);
            if (r == null) { reply(ex, 404, "{\"found\":false}"); return; }
            Map<String, Object> m = new HashMap<>();
            m.put("key", key); m.put("value", r.getValue());
            m.put("version", r.getVersion()); m.put("timestamp", r.getTimestamp());
            reply(ex, 200, gson.toJson(m));
        }

        private void handlePut(HttpExchange ex) throws IOException {
            Map<?, ?> body = gson.fromJson(new String(ex.getRequestBody().readAllBytes(), StandardCharsets.UTF_8), Map.class);
            String key = (String) body.get("key");
            long v = versionCounter.incrementAndGet();
            data.put(key, new KeyValueRecord(key, (String) body.get("value"), v));
            reply(ex, 200, "{\"success\":true,\"version\":" + v + "}");
        }

        private void handleDelete(HttpExchange ex) throws IOException {
            Map<?, ?> body = gson.fromJson(new String(ex.getRequestBody().readAllBytes(), StandardCharsets.UTF_8), Map.class);
            long v = versionCounter.incrementAndGet();
            data.remove((String) body.get("key"));
            reply(ex, 200, "{\"success\":true,\"isDeleted\":true,\"version\":" + v + "}");
        }

        private void reply(HttpExchange ex, int code, String body) throws IOException {
            byte[] b = body.getBytes(StandardCharsets.UTF_8);
            ex.getResponseHeaders().set("Content-Type", "application/json");
            ex.sendResponseHeaders(code, b.length);
            ex.getResponseBody().write(b);
            ex.close();
        }
    }

    // ------------------------------------------------------------------ Tiện ích
    static int pass = 0, fail = 0;

    static void check(boolean ok, String msg) {
        System.out.println("    " + (ok ? "[PASS] " : "[FAIL] ") + msg);
        if (ok) pass++; else fail++;
    }

    static void title(String s) {
        System.out.println("\n======================================================================");
        System.out.println("  " + s);
        System.out.println("======================================================================");
    }

    static int totalGets(DemoNode... nodes) {
        int n = 0;
        for (DemoNode d : nodes) n += d.getCount.get();
        return n;
    }

    // ---------------------------------------------------------------------- main
    public static void main(String[] args) throws Exception {
        if (args.length > 0 && args[0].equalsIgnoreCase("live")) {
            runLive();
            return;
        }

        DemoNode primary = new DemoNode(18001);
        DemoNode b1 = new DemoNode(18002);
        DemoNode b2 = new DemoNode(18003);
        List<String> backups = Arrays.asList(b1.url, b2.url);

        try {
            System.out.println("[SMART CLIENT PROXY] DEMO BAO CHUNG NHAT QUAN VA FAILOVER");
            scenario1CacheHit(primary, b1, b2, backups);
            scenario2ReadYourWrites(primary, b1, b2, backups);
            scenario3MonotonicReads(primary, b1, b2, backups);
            scenario5RemoteDelete(primary, b1, b2); // chay truoc TH4 vi TH4 tat Backup 2
            scenario4Failover(primary, b1, b2, backups);
        } finally {
            primary.stop(); b1.stop(); b2.stop();
        }

        System.out.printf("%n>>> KET QUA: %d PASS, %d FAIL%n", pass, fail);
        System.exit(fail == 0 ? 0 : 1);
    }

    // TH1: cache hit, cache het han, cache bi vo hieu hoa khi delete
    static void scenario1CacheHit(DemoNode p, DemoNode b1, DemoNode b2, List<String> backups) throws Exception {
        title("TH1: LOCAL CACHE HIT");
        SmartClientProxy proxy = new SmartClientProxy(p.url, backups, 1500, 500, 800);
        proxy.put("book:1", "Tanenbaum");
        b1.seed("book:1", p.data.get("book:1").getVersion(), "Tanenbaum");
        b2.seed("book:1", p.data.get("book:1").getVersion(), "Tanenbaum");

        int before = totalGets(p, b1, b2);
        KeyValueRecord r1 = proxy.get("book:1");
        KeyValueRecord r2 = proxy.get("book:1");
        check(r1 != null && r2 != null && "Tanenbaum".equals(r2.getValue()), "Doc dung gia tri 'Tanenbaum' hai lan lien tiep");
        check(totalGets(p, b1, b2) == before, "Khong co HTTP GET nao duoc gui (ca 2 lan deu Cache Hit)");

        System.out.println("  ... cho cache het han (TTL = 1500ms) ...");
        Thread.sleep(1700);
        proxy.get("book:1");
        check(totalGets(p, b1, b2) == before + 1, "Sau khi het TTL, Proxy goi mang lai dung 1 lan");

        proxy.delete("book:1");
        int beforeDel = totalGets(p, b1, b2);
        KeyValueRecord afterDel = proxy.get("book:1");
        check(afterDel == null, "Sau delete(), get() tra ve null (cache da bi vo hieu hoa)");
        check(totalGets(p, b1, b2) > beforeDel, "Sau delete(), Proxy phai goi mang (khong dung cache cu)");
    }

    // TH2: Backup tra ban cu hon lan ghi cua chinh Client
    static void scenario2ReadYourWrites(DemoNode p, DemoNode b1, DemoNode b2, List<String> backups) throws Exception {
        title("TH2: READ-YOUR-WRITES VIOLATION & FALLBACK");
        SmartClientProxy proxy = new SmartClientProxy(p.url, backups, 0, 500, 800); // tat cache de thay ro luong doc
        p.seed("user:101", 10, "500_USD");
        b1.seed("user:101", 10, "500_USD");
        b2.seed("user:101", 10, "500_USD");

        KeyValueRecord w = proxy.put("user:101", "900_USD"); // Primary cap v11; Backup chua kip nhan ban sao
        System.out.println("  Primary da o v" + w.getVersion() + ", hai Backup van o v10 (replication tre).");

        KeyValueRecord r = proxy.get("user:101");
        check(r != null && "900_USD".equals(r.getValue()), "Client doc duoc gia tri vua ghi '900_USD' (khong phai '500_USD')");
        check(r != null && r.getVersion() == w.getVersion(), "Version doc ra = version vua ghi (v" + w.getVersion() + ")");
        check(proxy.getLastReadVersion("user:101") == w.getVersion(), "lastReadVersions duoc cap nhat o nhanh fallback Primary");
    }

    // TH3: Backup thu hai cu hon Backup thu nhat ma Client da doc
    static void scenario3MonotonicReads(DemoNode p, DemoNode b1, DemoNode b2, List<String> backups) throws Exception {
        title("TH3: MONOTONIC READS VIOLATION & FALLBACK");
        SmartClientProxy proxy = new SmartClientProxy(p.url, backups, 0, 500, 800);
        p.seed("stock:7", 5, "v5");
        b1.seed("stock:7", 5, "v5"); // Backup 1 da cap nhat
        b2.seed("stock:7", 3, "v3"); // Backup 2 con cu

        KeyValueRecord first = proxy.get("stock:7");  // round-robin -> Backup 1
        KeyValueRecord second = proxy.get("stock:7"); // round-robin -> Backup 2 (cu) -> phai bi tu choi
        check(first != null && first.getVersion() == 5, "Lan doc 1 (Backup 1): v5");
        check(second != null && second.getVersion() == 5 && "v5".equals(second.getValue()),
                "Lan doc 2: Backup 2 tra v3 bi tu choi, Proxy lay v5 tu Primary (khong doc lui)");
        check(proxy.getLastReadVersion("stock:7") == 5, "lastReadVersions van la v5");
    }

    // TH5: Client khac xoa key, Backup 1 con tre
    static void scenario5RemoteDelete(DemoNode p, DemoNode b1, DemoNode b2) throws Exception {
        title("TH5: CLIENT KHAC XOA KEY");
        SmartClientProxy proxy = new SmartClientProxy(p.url, Arrays.asList(b1.url, b2.url), 0, 500, 800);
        p.seed("k", 1, "old"); b1.seed("k", 1, "old"); b2.seed("k", 1, "old");

        proxy.get("k");                          // Backup 1: v1
        p.data.remove("k"); b2.data.remove("k"); // Backup 1 con tre
        check(proxy.get("k") == null, "Thay key da bi xoa");
        check(proxy.get("k") == null, "Khong doc lai gia tri cu tu Backup tre");
    }

    // TH4: Backup timeout roi Backup sap han -> Primary
    static void scenario4Failover(DemoNode p, DemoNode b1, DemoNode b2, List<String> backups) throws Exception {
        title("TH4: AUTOMATIC FAILOVER ON TIMEOUT / CRASH");
        SmartClientProxy proxy = new SmartClientProxy(p.url, backups, 0, 500, 800);
        p.seed("cfg:1", 1, "ON");
        b1.seed("cfg:1", 1, "ON");
        b2.seed("cfg:1", 1, "ON");

        b1.delayMs = 3000; // Backup 1 treo, vuot readTimeout 800ms
        KeyValueRecord a = proxy.get("cfg:1");
        check(a != null && "ON".equals(a.getValue()), "Backup 1 timeout -> tu dong chuyen sang Backup 2 va van doc duoc");

        b2.stop(); // Backup 2 sap han
        KeyValueRecord b = proxy.get("cfg:1");
        check(b != null && "ON".equals(b.getValue()), "Backup 1 timeout + Backup 2 mat ket noi -> tu dong chuyen ve Primary");
        b1.delayMs = 0;
    }

    // ------------------------------------------------------- Che do thu tren cum that
    static void runLive() {
        String primary = "http://localhost:8001";
        List<String> backups = Arrays.asList("http://localhost:8002", "http://localhost:8003");
        SmartClientProxy proxy = new SmartClientProxy(primary, backups);
        try {
            System.out.println(">>> [1] PUT('account:101', '500_USD')");
            proxy.put("account:101", "500_USD");
            System.out.println(">>> [2] GET ngay sau do (Read-Your-Writes)");
            KeyValueRecord rec = proxy.get("account:101");
            System.out.println("    => " + rec);
            System.out.println(">>> [3] DELETE roi GET");
            proxy.delete("account:101");
            System.out.println("    => " + proxy.get("account:101"));
        } catch (Exception e) {
            System.err.println("Loi: " + e.getMessage()
                    + "\n(Luu y: Primary can co endpoint GET /api/get de fallback hoat dong - xem muc 3.1 README)");
        }
    }
}
