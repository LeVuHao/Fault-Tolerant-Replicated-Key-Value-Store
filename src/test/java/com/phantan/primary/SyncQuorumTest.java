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
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FN-07 — SYNC quorum + 503.
 *
 * Kiểm chứng nghiệp vụ QT-04 / BR-12 / BR-13:
 * - Đủ W ACK -> 200.
 * - Thiếu W ACK -> 503 WRITE_QUORUM_NOT_REACHED.
 * - ACK = backup trả body {"status":"ACK"}, KHÔNG tính SKIPPED_STALE hay timeout.
 * - Entry vẫn nằm trong WAL dù trả 503.
 */
class SyncQuorumTest {

    private static final Gson GSON = new Gson();
    private static final HttpClient HTTP = HttpClient.newHttpClient();

    @TempDir
    Path tempDir;

    private final List<AutoCloseable> closeables = new ArrayList<>();

    @AfterEach
    void tearDown() {
        for (AutoCloseable closeable : closeables) {
            try {
                closeable.close();
            } catch (Exception ignored) {
                // bỏ qua
            }
        }
        closeables.clear();
    }

    // ---------------------------------------------------------------- TC-07-01

    @Test
    void tra200KhiDuHaiBackupAck() throws Exception {
        FakeReplica r1 = fakeReplica("ACK", 0);
        FakeReplica r2 = fakeReplica("ACK", 0);
        int port = freePort();
        startPrimary(port, List.of(r1.url(), r2.url()), 2, 2000L);

        HttpResponse<String> res = postJson(putUrl(port), "{\"key\":\"k1\",\"value\":\"v1\"}");

        assertEquals(200, res.statusCode());
        Map<?, ?> body = GSON.fromJson(res.body(), Map.class);
        assertEquals(true, body.get("success"));
        assertEquals(1, intOf(body.get("version")));
        assertEquals(2, intOf(body.get("ackedReplicas")));
        assertEquals(2, intOf(body.get("requiredQuorum")));
    }

    // ---------------------------------------------------------------- TC-07-02

    @Test
    void tra503KhiMotBackupChetVaWBang2() throws Exception {
        FakeReplica r1 = fakeReplica("ACK", 0);
        int port = freePort();
        startPrimary(port, List.of(r1.url(), deadReplicaUrl()), 2, 2000L);

        HttpResponse<String> res = postJson(putUrl(port), "{\"key\":\"k1\",\"value\":\"v1\"}");

        assertEquals(503, res.statusCode());
        Map<?, ?> body = GSON.fromJson(res.body(), Map.class);
        assertEquals("WRITE_QUORUM_NOT_REACHED", body.get("error"));
        assertEquals(1, intOf(body.get("ackedReplicas")));
        assertEquals(2, intOf(body.get("requiredQuorum")));
        assertEquals(true, body.get("durable"));
    }

    // ---------------------------------------------------------------- TC-07-03

    @Test
    void tra200KhiWBang1VaMotBackupAck() throws Exception {
        FakeReplica r1 = fakeReplica("ACK", 0);
        int port = freePort();
        startPrimary(port, List.of(r1.url(), deadReplicaUrl()), 1, 2000L);

        HttpResponse<String> res = postJson(putUrl(port), "{\"key\":\"k1\",\"value\":\"v1\"}");

        assertEquals(200, res.statusCode());
        Map<?, ?> body = GSON.fromJson(res.body(), Map.class);
        assertEquals(true, body.get("success"));
        assertEquals(1, intOf(body.get("ackedReplicas")));
        assertEquals(1, intOf(body.get("requiredQuorum")));
    }

    // ---------------------------------------------------------------- TC-07-04

    @Test
    void skippedStaleKhongDuocTinhLaAck() throws Exception {
        FakeReplica r1 = fakeReplica("ACK", 0);
        FakeReplica r2 = fakeReplica("SKIPPED_STALE", 0);
        int port = freePort();
        startPrimary(port, List.of(r1.url(), r2.url()), 2, 2000L);

        HttpResponse<String> res = postJson(putUrl(port), "{\"key\":\"k1\",\"value\":\"v1\"}");

        assertEquals(503, res.statusCode());
        Map<?, ?> body = GSON.fromJson(res.body(), Map.class);
        assertEquals("WRITE_QUORUM_NOT_REACHED", body.get("error"));
        assertEquals(1, intOf(body.get("ackedReplicas")));
        assertEquals(1, r2.receivedCount());
    }

    // ---------------------------------------------------------------- TC-07-05

    @Test
    void timeoutKhongDuocTinhLaAck() throws Exception {
        FakeReplica r1 = fakeReplica("ACK", 0);
        FakeReplica r2 = fakeReplica("ACK", 1500);
        int port = freePort();
        startPrimary(port, List.of(r1.url(), r2.url()), 2, 300L);

        HttpResponse<String> res = postJson(putUrl(port), "{\"key\":\"k1\",\"value\":\"v1\"}");

        assertEquals(503, res.statusCode());
        Map<?, ?> body = GSON.fromJson(res.body(), Map.class);
        assertEquals(1, intOf(body.get("ackedReplicas")));
    }

    // ---------------------------------------------------------------- TC-07-06

    @Test
    void entryVanNamTrongWalSauKhiThieuQuorum() throws Exception {
        int port = freePort();
        Path wal = tempDir.resolve("wal-quorum.jsonl");
        startPrimaryWithWal(port, List.of(deadReplicaUrl(), deadReplicaUrl()), 2, 1000L, wal);

        HttpResponse<String> put = postJson(putUrl(port), "{\"key\":\"k1\",\"value\":\"v1\"}");
        assertEquals(503, put.statusCode());

        HttpResponse<String> walDump = getJson("http://127.0.0.1:" + port + "/api/wal");
        assertEquals(200, walDump.statusCode());
        Map<?, ?> body = GSON.fromJson(walDump.body(), Map.class);
        assertEquals(1, intOf(body.get("currentVersion")));
        assertEquals(1, intOf(body.get("walLength")));
    }

    // ---------------------------------------------------------------- DELETE quorum

    @Test
    void deleteCungTra503KhiThieuQuorum() throws Exception {
        FakeReplica r1 = fakeReplica("ACK", 0);
        int port = freePort();
        startPrimary(port, List.of(r1.url(), deadReplicaUrl()), 2, 2000L);

        HttpResponse<String> res = postJson(deleteUrl(port), "{\"key\":\"k1\"}");

        assertEquals(503, res.statusCode());
        Map<?, ?> body = GSON.fromJson(res.body(), Map.class);
        assertEquals("WRITE_QUORUM_NOT_REACHED", body.get("error"));
        assertEquals(true, body.get("durable"));
    }

    // ================================================================ helpers

    private void startPrimary(int port, List<String> replicas, int writeQuorum, long timeoutMillis)
            throws Exception {
        startPrimaryWithWal(port, replicas, writeQuorum, timeoutMillis,
                tempDir.resolve("wal-" + UUID.randomUUID() + ".jsonl"));
    }

    private void startPrimaryWithWal(int port, List<String> replicas, int writeQuorum,
                                     long timeoutMillis, Path wal) throws Exception {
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

    private static String deadReplicaUrl() throws IOException {
        return "http://127.0.0.1:" + freePort();
    }

    private static String putUrl(int port) {
        return "http://127.0.0.1:" + port + "/api/put";
    }

    private static String deleteUrl(int port) {
        return "http://127.0.0.1:" + port + "/api/delete";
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
     * Backup giả: trả {@code {"status": <status>}} sau {@code delayMillis}.
     */
    private static final class FakeReplica implements AutoCloseable {
        private final HttpServer server;
        private final ExecutorService executor;
        private final String status;
        private final long delayMillis;
        private final AtomicInteger received = new AtomicInteger();
        private final int port;

        FakeReplica(String status, long delayMillis) throws IOException {
            this.status = status;
            this.delayMillis = delayMillis;
            this.server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            this.port = server.getAddress().getPort();
            this.executor = Executors.newCachedThreadPool();
            server.setExecutor(executor);
            server.createContext("/api/replicate", this::handle);
            server.start();
        }

        String url() {
            return "http://127.0.0.1:" + port;
        }

        int receivedCount() {
            return received.get();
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
            executor.shutdownNow();
        }
    }
}
