package com.phantan.primary;

import com.google.gson.Gson;
import com.phantan.common.KeyValueRecord;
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
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * FN-09 — FIFO theo từng backup + retry nền.
 *
 * <p>Kiểm chứng nghiệp vụ QT-04 / QT-05:</p>
 * <ul>
 *   <li><b>BR-15</b> — gửi FIFO cho từng backup, không đảo thứ tự.</li>
 *   <li><b>BR-17</b> — ASYNC vẫn giữ đúng thứ tự gửi.</li>
 *   <li><b>BR-18</b> — retry không tạo entry trùng, không drop âm thầm.</li>
 * </ul>
 */
class ReplicationOrderTest {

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

    // ---------------------------------------------------------------- TC-09-01

    @Test
    void tc0901_async_backupNhanDung100EntryTheoThuTu() throws Exception {
        FakeReplica replica = fakeReplica(0, 0);
        int port = freePort();
        startPrimary(port, List.of(replica.url()), "ASYNC", 0);

        for (int i = 1; i <= 100; i++) {
            HttpResponse<String> res = postJson(putUrl(port),
                    "{\"key\":\"k" + i + "\",\"value\":\"v" + i + "\"}");
            assertEquals(200, res.statusCode(), "PUT thu " + i + " phai thanh cong (ASYNC)");
        }

        awaitTrue(() -> replica.versions().size() == 100, 15_000,
                "Backup phai nhan du 100 entry, thuc te: " + replica.versions().size());
        assertEquals(expectedVersions(1, 100), replica.versions(),
                "BR-15/BR-17: backup phai nhan dung thu tu v1..v100");
    }

    // ---------------------------------------------------------------- TC-09-02

    @Test
    void tc0902_backupChamKhongEntryNaoVuotMat() throws Exception {
        FakeReplica replica = fakeReplica(15, 0);   // chậm 15ms mỗi request
        int port = freePort();
        startPrimary(port, List.of(replica.url()), "ASYNC", 0);

        for (int i = 1; i <= 30; i++) {
            assertEquals(200, postJson(putUrl(port),
                    "{\"key\":\"k" + i + "\",\"value\":\"v" + i + "\"}").statusCode());
        }

        awaitTrue(() -> replica.versions().size() == 30, 20_000,
                "Backup cham phai nhan du 30 entry, thuc te: " + replica.versions().size());
        assertEquals(expectedVersions(1, 30), replica.versions(),
                "BR-15: entry sau khong duoc vuot mat entry truoc");
    }

    // ---------------------------------------------------------------- TC-09-03

    @Test
    void tc0903_sync_vanGiunguyenThuTuVaTra200() throws Exception {
        FakeReplica replica = fakeReplica(0, 0);
        int port = freePort();
        startPrimary(port, List.of(replica.url()), "SYNC", 1);

        for (int i = 1; i <= 50; i++) {
            HttpResponse<String> res = postJson(putUrl(port),
                    "{\"key\":\"k" + i + "\",\"value\":\"v" + i + "\"}");
            assertEquals(200, res.statusCode());
            Map<?, ?> body = GSON.fromJson(res.body(), Map.class);
            assertEquals(1, ((Number) body.get("ackedReplicas")).intValue());
        }

        awaitTrue(() -> replica.versions().size() == 50, 10_000, "Backup phai nhan du 50 entry");
        assertEquals(expectedVersions(1, 50), replica.versions(),
                "SYNC cung phai di qua FIFO cua tung backup");
    }

    // ---------------------------------------------------------------- TC-09-04

    @Test
    void tc0904_retryNenKhiBackupLoiTamThoi() throws Exception {
        // Hai request đầu trả HTTP 500, lần thứ 3 ACK -> không được mất entry.
        FakeReplica replica = fakeReplica(0, 2);
        int port = freePort();
        startPrimary(port, List.of(replica.url()), "ASYNC", 0);

        assertEquals(200, postJson(putUrl(port), "{\"key\":\"k1\",\"value\":\"v1\"}").statusCode());

        awaitTrue(() -> replica.versions().size() == 1, 10_000,
                "Retry phai dua duoc entry toi backup sau khi loi tam thoi");
        assertEquals(List.of(1L), replica.versions());
        assertEquals(3, replica.attempts(), "Phai co dung 3 lan gui: 2 loi + 1 ACK");

        Map<?, ?> stats = replicaStats(port, 0);
        assertTrue(((Number) stats.get("retries")).longValue() >= 2,
                "Phai dem duoc so lan retry, thuc te: " + stats.get("retries"));
        assertEquals(0L, ((Number) stats.get("dropped")).longValue(),
                "Retry thanh cong thi khong duoc tinh la drop");
    }

    // ---------------------------------------------------------------- TC-09-05

    @Test
    void tc0905_statusCoSoLieuQueueVaRetryCuaTungBackup() throws Exception {
        FakeReplica r1 = fakeReplica(0, 0);
        FakeReplica r2 = fakeReplica(0, 0);
        int port = freePort();
        startPrimary(port, List.of(r1.url(), r2.url()), "ASYNC", 2);

        assertEquals(200, postJson(putUrl(port), "{\"key\":\"k1\",\"value\":\"v1\"}").statusCode());
        awaitTrue(() -> r1.versions().size() == 1 && r2.versions().size() == 1, 10_000,
                "Ca hai backup phai nhan duoc entry");

        Map<?, ?> status = getStatus(port);
        assertEquals("PRIMARY", status.get("role"));
        Map<?, ?> replication = (Map<?, ?>) status.get("replication");
        assertEquals("ASYNC", replication.get("mode"));
        assertEquals(2, ((Number) replication.get("writeQuorum")).intValue());

        List<?> replicas = (List<?>) replication.get("replicas");
        assertEquals(2, replicas.size(), "Phai bao cao du 2 backup");
        for (Object item : replicas) {
            Map<?, ?> replica = (Map<?, ?>) item;
            assertTrue(replica.containsKey("queueSize"), "Thieu queueSize");
            assertTrue(replica.containsKey("retries"), "Thieu retries");
            assertTrue(replica.containsKey("dropped"), "Thieu dropped");
            assertTrue(replica.containsKey("lastAckedVersion"), "Thieu lastAckedVersion");
            assertEquals(1L, ((Number) replica.get("lastAckedVersion")).longValue());
        }
    }

    // ---------------------------------------------------------------- TC-09-06

    @Test
    void tc0906_tombstoneCungDiTheoFifo() throws Exception {
        FakeReplica replica = fakeReplica(5, 0);
        int port = freePort();
        startPrimary(port, List.of(replica.url()), "ASYNC", 0);

        assertEquals(200, postJson(putUrl(port), "{\"key\":\"k1\",\"value\":\"v1\"}").statusCode());
        assertEquals(200, postJson(deleteUrl(port), "{\"key\":\"k1\"}").statusCode());
        assertEquals(200, postJson(putUrl(port), "{\"key\":\"k1\",\"value\":\"v2\"}").statusCode());

        awaitTrue(() -> replica.versions().size() == 3, 10_000, "Phai nhan du 3 entry");
        assertEquals(List.of(1L, 2L, 3L), replica.versions(),
                "BR-07 + BR-15: tombstone cung phai giu dung thu tu");
    }

    // ---------------------------------------------------------------- TC-09-07

    @Test
    void tc0907_backupChetRoiSongLai_khongMatEntryVaKhongDaoThuTu() throws Exception {
        FakeReplica replica = fakeReplica(0, 0);
        int port = freePort();
        startPrimary(port, List.of(replica.url()), "ASYNC", 0);

        replica.setFailing(true);
        for (int i = 1; i <= 5; i++) {
            assertEquals(200, postJson(putUrl(port),
                    "{\"key\":\"k" + i + "\",\"value\":\"v" + i + "\"}").statusCode());
        }

        // Backup chết: entry phải nằm chờ trong queue, KHÔNG được nhảy cóc sang v sau.
        awaitTrue(() -> {
            try {
                return ((Number) replicaStats(port, 0).get("queueSize")).intValue() > 0;
            } catch (Exception e) {
                return false;
            }
        }, 5_000, "Entry phai nam trong queue khi backup chet");
        assertEquals(List.of(), replica.versions(), "Backup chet thi khong duoc nhan entry nao");

        replica.setFailing(false);
        awaitTrue(() -> replica.versions().size() == 5, 20_000,
                "Sau khi backup song lai, retry phai giao du 5 entry; thuc te: " + replica.versions());
        assertEquals(expectedVersions(1, 5), replica.versions(),
                "Retry phai giao dung thu tu, khong nhay coc");
        assertEquals(0L, ((Number) replicaStats(port, 0).get("dropped")).longValue(),
                "Khong duoc bo entry nao (neu bo se tao lo hong version)");
    }

    // ---------------------------------------------------------------- TC-09-08

    @Test
    void tc0908_statusBaoTrangThaiRetryVaVersionDangKet() throws Exception {
        ReplicaQueue queue = new ReplicaQueue("http://localhost:59999",
                record -> ReplicaQueue.SendOutcome.FAILED, 8, 20L, 20L);
        try {
            CompletableFuture<Boolean> ticket =
                    queue.enqueue(new KeyValueRecord("k1", "v1", 7L));

            awaitTrue(() -> "RETRYING".equals(queue.snapshot().get("state")), 3_000,
                    "Phai bao state=RETRYING khi entry chua duoc ACK");
            awaitTrue(() -> ((Number) queue.snapshot().get("stuckAttempts")).intValue() >= 3, 5_000,
                    "stuckAttempts phai tang theo so lan gui lai");

            Map<String, Object> snap = queue.snapshot();
            assertEquals(7L, ((Number) snap.get("stuckVersion")).longValue(),
                    "stuckVersion phai la version dang bi ket");
            assertEquals(0L, ((Number) snap.get("dropped")).longValue(),
                    "Dang retry thi chua duoc tinh la dropped");
            assertTrue(ticket.isDone() && !ticket.get(),
                    "Future phai hoan tat false ngay sau lan gui dau -> SYNC khong phai cho chuoi retry");
        } finally {
            queue.close();
        }

        // Sau khi server dung: state=CLOSED, entry dang retry bi tinh la dropped (khong am tham).
        Map<String, Object> after = queue.snapshot();
        assertEquals("CLOSED", after.get("state"));
        assertEquals(1L, ((Number) after.get("dropped")).longValue());
        assertEquals(0L, ((Number) after.get("stuckVersion")).longValue());
    }

    // ================================================================ helpers

    private void startPrimary(int port, List<String> replicas, String mode, int writeQuorum)
            throws Exception {
        Path wal = tempDir.resolve("wal-" + UUID.randomUUID() + ".jsonl");
        PrimaryServer primary = new PrimaryServer(port, replicas, wal);
        primary.setWriteQuorum(writeQuorum);
        primary.setReplicationTimeoutMillis(2000L);
        primary.start();
        closeables.add(primary::stop);

        HttpResponse<String> res = postJson("http://127.0.0.1:" + port + "/api/mode?mode=" + mode, "{}");
        assertEquals(200, res.statusCode());
    }

    private FakeReplica fakeReplica(long delayMillis, int failFirstAttempts) throws IOException {
        FakeReplica replica = new FakeReplica(delayMillis, failFirstAttempts);
        closeables.add(replica);
        return replica;
    }

    private static Map<?, ?> getStatus(int port) throws Exception {
        HttpResponse<String> res = HTTP.send(
                HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/api/status"))
                        .GET().build(),
                HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
        assertEquals(200, res.statusCode());
        return GSON.fromJson(res.body(), Map.class);
    }

    @SuppressWarnings("unchecked")
    private static Map<?, ?> replicaStats(int port, int index) throws Exception {
        Map<?, ?> replication = (Map<?, ?>) getStatus(port).get("replication");
        List<?> replicas = (List<?>) replication.get("replicas");
        return (Map<?, ?>) replicas.get(index);
    }

    private static List<Long> expectedVersions(int from, int to) {
        List<Long> versions = new ArrayList<>();
        for (long v = from; v <= to; v++) {
            versions.add(v);
        }
        return versions;
    }

    private static void awaitTrue(BooleanSupplier condition, long timeoutMillis, String message) {
        long deadline = System.nanoTime() + timeoutMillis * 1_000_000L;
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            try {
                Thread.sleep(20);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                fail("Bi ngat khi dang cho: " + message);
            }
        }
        fail(message);
    }

    private static int freePort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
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

    /**
     * Backup giả: ghi lại thứ tự version nhận được, có thể chậm hoặc lỗi N lần đầu.
     */
    private static final class FakeReplica implements AutoCloseable {
        private final HttpServer server;
        private final ExecutorService executor;
        private final long delayMillis;
        private final AtomicInteger remainingFailures;
        private final AtomicInteger attempts = new AtomicInteger();
        private final List<Long> received = Collections.synchronizedList(new ArrayList<>());
        private final int port;
        private volatile boolean failing;

        FakeReplica(long delayMillis, int failFirstAttempts) throws IOException {
            this.delayMillis = delayMillis;
            this.remainingFailures = new AtomicInteger(failFirstAttempts);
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

        List<Long> versions() {
            synchronized (received) {
                return new ArrayList<>(received);
            }
        }

        int attempts() {
            return attempts.get();
        }

        /** Bật/tắt "backup chết": trả HTTP 500 cho mọi request. */
        void setFailing(boolean failing) {
            this.failing = failing;
        }

        private void handle(HttpExchange exchange) throws IOException {
            attempts.incrementAndGet();
            String body;
            try (var in = exchange.getRequestBody()) {
                body = new String(in.readAllBytes(), StandardCharsets.UTF_8);
            }

            if (failing || remainingFailures.getAndUpdate(value -> value > 0 ? value - 1 : 0) > 0) {
                send(exchange, 500, "{\"error\":\"FAIL_TAM_THOI\"}");
                return;
            }

            KeyValueRecord record = GSON.fromJson(body, KeyValueRecord.class);
            if (delayMillis > 0) {
                try {
                    Thread.sleep(delayMillis);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            if (record != null) {
                received.add(record.getVersion());
            }
            send(exchange, 200, "{\"status\":\"ACK\"}");
        }

        private static void send(HttpExchange exchange, int status, String body) throws IOException {
            byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type", "application/json; charset=UTF-8");
            exchange.sendResponseHeaders(status, bytes.length);
            try (OutputStream out = exchange.getResponseBody()) {
                out.write(bytes);
            }
        }

        @Override
        public void close() {
            server.stop(0);
            executor.shutdownNow();
        }
    }
}
