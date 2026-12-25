package com.phantan.primary;

import com.google.gson.Gson;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FN-10 — Dedup requestId (in-memory).
 *
 * Kiem chuan nghiep vu BR-04 / BR-14:
 * - Cung requestId gui 2 lan -> cung version, chi co 1 entry WAL.
 * - RequestId khac -> version moi binh thuong.
 * - Retry khong cap seq moi.
 */
class DedupIdempotencyTest {

    private static final Gson GSON = new Gson();
    private static final HttpClient HTTP = HttpClient.newHttpClient();

    @TempDir
    Path tempDir;

    private final List<AutoCloseable> closeables = new ArrayList<>();

    @AfterEach
    void tearDown() {
        System.clearProperty("kv.dedupCapacity");
        for (AutoCloseable closeable : closeables) {
            try {
                closeable.close();
            } catch (Exception ignored) {
                // bo qua
            }
        }
        closeables.clear();
    }

    // ---------------------------------------------------------------- TC-10-01

    @Test
    void cungRequestIdGui2LanTraCungVersionVaWal1Dong() throws Exception {
        // Chua bat backup -> W=2 se bi 503, nhung van co version va WAL entry.
        // Dung W=1 voi 1 backup fake ACK de nhan 200 va de quyet dinh dedup.
        FakeReplica r1 = fakeReplica("ACK", 0);
        int port = freePort();
        startPrimary(port, List.of(r1.url()), 1, 2000L);

        String body1 = "{\"key\":\"k1\",\"value\":\"v1\",\"requestId\":\"req-abc\"}";
        HttpResponse<String> res1 = postJson(putUrl(port), body1);
        assertEquals(200, res1.statusCode());
        Map<?, ?> b1 = GSON.fromJson(res1.body(), Map.class);
        assertEquals(true, b1.get("success"));
        long version1 = intOf(b1.get("version"));
        assertEquals(1, version1);

        // Gui lai cung requestId
        HttpResponse<String> res2 = postJson(putUrl(port), body1);
        assertEquals(200, res2.statusCode());
        Map<?, ?> b2 = GSON.fromJson(res2.body(), Map.class);
        assertEquals(true, b2.get("success"));
        assertEquals(version1, intOf(b2.get("version")), "Cung requestId phai tra cung version");
        assertEquals(true, b2.get("dedup"), "Lan thu 2 phai co co dedup=true");

        // WAL chi co 1 dong
        HttpResponse<String> walDump = getJson("http://127.0.0.1:" + port + "/api/wal");
        assertEquals(200, walDump.statusCode());
        Map<?, ?> walBody = GSON.fromJson(walDump.body(), Map.class);
        assertEquals(1, intOf(walBody.get("walLength")), "WAL chi duoc phep co 1 entry");
    }

    // ---------------------------------------------------------------- TC-10-02

    @Test
    void requestIdKhacTraVersionMoi() throws Exception {
        FakeReplica r1 = fakeReplica("ACK", 0);
        int port = freePort();
        startPrimary(port, List.of(r1.url()), 1, 2000L);

        HttpResponse<String> res1 = postJson(putUrl(port), "{\"key\":\"k1\",\"value\":\"v1\",\"requestId\":\"req-1\"}");
        assertEquals(200, res1.statusCode());
        long v1 = intOf(GSON.fromJson(res1.body(), Map.class).get("version"));

        HttpResponse<String> res2 = postJson(putUrl(port), "{\"key\":\"k1\",\"value\":\"v2\",\"requestId\":\"req-2\"}");
        assertEquals(200, res2.statusCode());
        long v2 = intOf(GSON.fromJson(res2.body(), Map.class).get("version"));

        assertEquals(v1 + 1, v2, "RequestId khac phai cap version moi");
    }

    // ---------------------------------------------------------------- TC-10-03

    @Test
    void khongCoRequestIdVanHoatDongBinhThuong() throws Exception {
        FakeReplica r1 = fakeReplica("ACK", 0);
        int port = freePort();
        startPrimary(port, List.of(r1.url()), 1, 2000L);

        HttpResponse<String> res1 = postJson(putUrl(port), "{\"key\":\"k1\",\"value\":\"v1\"}");
        assertEquals(200, res1.statusCode());
        assertEquals(1, intOf(GSON.fromJson(res1.body(), Map.class).get("version")));

        HttpResponse<String> res2 = postJson(putUrl(port), "{\"key\":\"k1\",\"value\":\"v2\"}");
        assertEquals(200, res2.statusCode());
        assertEquals(2, intOf(GSON.fromJson(res2.body(), Map.class).get("version")),
                "Khong co requestId thi moi lan write deu cap version moi");
    }

    // ---------------------------------------------------------------- TC-10-04 (Tầng 2)

    @Test
    void retrySauRestartVanNhanVersionCu() throws Exception {
        FakeReplica r1 = fakeReplica("ACK", 0);
        int port = freePort();
        Path wal = tempDir.resolve("wal-dedup-restart.jsonl");
        String body = "{\"key\":\"k1\",\"value\":\"v1\",\"requestId\":\"req-restart\"}";

        PrimaryServer first = startPrimaryWithWal(port, List.of(r1.url()), 1, 2000L, wal);
        HttpResponse<String> res1 = postJson(putUrl(port), body);
        assertEquals(200, res1.statusCode());
        long version = intOf(GSON.fromJson(res1.body(), Map.class).get("version"));
        first.stop();

        startPrimaryWithWal(port, List.of(r1.url()), 1, 2000L, wal);
        HttpResponse<String> res2 = postJson(putUrl(port), body);

        assertEquals(200, res2.statusCode());
        Map<?, ?> body2 = GSON.fromJson(res2.body(), Map.class);
        assertEquals(version, intOf(body2.get("version")), "Retry sau restart phai tra version cu, khong cap seq moi");
        assertEquals(true, body2.get("dedup"), "Dedup phai duoc rebuild tu WAL sau restart");

        Map<?, ?> walBody = GSON.fromJson(
                getJson("http://127.0.0.1:" + port + "/api/wal").body(), Map.class);
        assertEquals(1, intOf(walBody.get("walLength")), "Retry sau restart khong duoc ghi them entry WAL");
        assertEquals(1, intOf(walBody.get("currentVersion")));
    }

    // ---------------------------------------------------------------- TC-10-05 (Tầng 2)

    @Test
    void dedupGioiHanKichThuocTheoLRU() throws Exception {
        System.setProperty("kv.dedupCapacity", "2");
        FakeReplica r1 = fakeReplica("ACK", 0);
        int port = freePort();
        startPrimary(port, List.of(r1.url()), 1, 2000L);

        assertEquals(200, postJson(putUrl(port), "{\"key\":\"a\",\"value\":\"1\",\"requestId\":\"r1\"}").statusCode());
        assertEquals(200, postJson(putUrl(port), "{\"key\":\"b\",\"value\":\"2\",\"requestId\":\"r2\"}").statusCode());
        assertEquals(200, postJson(putUrl(port), "{\"key\":\"c\",\"value\":\"3\",\"requestId\":\"r3\"}").statusCode());

        // r3 con trong LRU -> tra dung version cu
        HttpResponse<String> retryR3 = postJson(putUrl(port), "{\"key\":\"c\",\"value\":\"3\",\"requestId\":\"r3\"}");
        assertEquals(3, intOf(GSON.fromJson(retryR3.body(), Map.class).get("version")));

        // r1 da bi day ra khoi LRU (capacity=2) -> phai cap version moi
        HttpResponse<String> retryR1 = postJson(putUrl(port), "{\"key\":\"a\",\"value\":\"1\",\"requestId\":\"r1\"}");
        assertEquals(4, intOf(GSON.fromJson(retryR1.body(), Map.class).get("version")),
                "requestId da bi evict thi phai cap version moi");
    }

    // ---------------------------------------------------------------- TC-10-06 (Tầng 2)

    @Test
    void clearXoaCaDedup() throws Exception {
        FakeReplica r1 = fakeReplica("ACK", 0);
        int port = freePort();
        startPrimary(port, List.of(r1.url()), 1, 2000L);
        String body = "{\"key\":\"k1\",\"value\":\"v1\",\"requestId\":\"req-clear\"}";

        assertEquals(200, postJson(putUrl(port), body).statusCode());
        assertEquals(200, postJson("http://127.0.0.1:" + port + "/api/clear", "{}").statusCode());

        HttpResponse<String> res = postJson(putUrl(port), body);
        assertEquals(200, res.statusCode());
        Map<?, ?> respBody = GSON.fromJson(res.body(), Map.class);
        assertEquals(1, intOf(respBody.get("version")));
        assertFalse(respBody.containsKey("dedup"), "Sau /api/clear phai la write moi, khong duoc tra dedup cu");
    }

    // ---------------------------------------------------------------- TC-10-07 (Tầng 2)

    @Test
    void dedupCapacityDocTuSystemProperty() {
        assertEquals(PrimaryServer.DEFAULT_DEDUP_CAPACITY, PrimaryServer.resolveDedupCapacity());

        System.setProperty("kv.dedupCapacity", "7");
        assertEquals(7, PrimaryServer.resolveDedupCapacity());

        System.setProperty("kv.dedupCapacity", "khong-phai-so");
        assertEquals(PrimaryServer.DEFAULT_DEDUP_CAPACITY, PrimaryServer.resolveDedupCapacity());

        System.setProperty("kv.dedupCapacity", "0");
        assertEquals(PrimaryServer.DEFAULT_DEDUP_CAPACITY, PrimaryServer.resolveDedupCapacity());
    }

    // ================================================================ helpers

    private PrimaryServer startPrimaryWithWal(int port, List<String> replicas, int writeQuorum,
                                              long timeoutMillis, Path wal) throws Exception {
        PrimaryServer primary = new PrimaryServer(port, replicas, wal);
        primary.setWriteQuorum(writeQuorum);
        primary.setReplicationTimeoutMillis(timeoutMillis);
        primary.start();
        closeables.add(primary::stop);
        return primary;
    }

    private void startPrimary(int port, List<String> replicas, int writeQuorum, long timeoutMillis)
            throws Exception {
        Path wal = tempDir.resolve("wal-" + UUID.randomUUID() + ".jsonl");
        PrimaryServer primary = new PrimaryServer(port, replicas, wal);
        primary.setWriteQuorum(writeQuorum);
        primary.setReplicationTimeoutMillis(timeoutMillis);
        primary.start();
        closeables.add(primary::stop);
    }

    private FakeReplica fakeReplica(String status, long delayMillis) throws IOException {
        FakeReplica replica = new FakeReplica(status, delayMillis);
        closeables.add(replica);
        return replica;
    }

    private static int freePort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }

    private static String putUrl(int port) {
        return "http://127.0.0.1:" + port + "/api/put";
    }

    private static HttpResponse<String> postJson(String url, String json) throws Exception {
        HttpRequest request = HttpRequest.newBuilder(URI.create(url))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(json, StandardCharsets.UTF_8))
                .build();
        return HTTP.send(request, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
    }

    private static HttpResponse<String> getJson(String url) throws Exception {
        HttpRequest request = HttpRequest.newBuilder(URI.create(url)).GET().build();
        return HTTP.send(request, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
    }

    private static int intOf(Object value) {
        return ((Number) value).intValue();
    }

    /**
     * Backup gia: tra {"status": <status>} sau delayMillis.
     */
    private static final class FakeReplica implements AutoCloseable {
        private final HttpServer server;
        private final AtomicInteger received = new AtomicInteger();
        private final String status;
        private final long delayMillis;
        private final int port;

        FakeReplica(String status, long delayMillis) throws IOException {
            this.status = status;
            this.delayMillis = delayMillis;
            this.server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            this.port = server.getAddress().getPort();
            server.createContext("/api/replicate", this::handle);
            server.start();
        }

        String url() {
            return "http://127.0.0.1:" + port;
        }

        private void handle(HttpExchange exchange) throws IOException {
            received.incrementAndGet();
            try (var in = exchange.getRequestBody()) {
                in.readAllBytes();
            }
            if (delayMillis > 0) {
                try {
                    Thread.sleep(delayMillis);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            byte[] body = ("{\"status\":\"" + status + "\"}")
                    .getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type", "application/json; charset=UTF-8");
            exchange.sendResponseHeaders(200, body.length);
            try (OutputStream out = exchange.getResponseBody()) {
                out.write(body);
            }
        }

        @Override
        public void close() {
            server.stop(0);
        }
    }
}
