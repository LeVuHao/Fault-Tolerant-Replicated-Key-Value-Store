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
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * QT-05 E1 — chính sách queue đầy (phương án B: fail fast trước khi cấp version).
 *
 * <p>Kiểm chứng:</p>
 * <ul>
 *   <li>Queue của bất kỳ backup nào đầy → {@code 503 REPLICATION_QUEUE_FULL}, {@code durable=false}.</li>
 *   <li>Write bị từ chối <b>không</b> tiêu version và <b>không</b> ghi WAL (không tạo lỗ hổng version).</li>
 *   <li>All-or-nothing: một backup đầy thì backup còn lại cũng không nhận entry.</li>
 *   <li>Drain xong thì write được nhận lại, version liền mạch; dedup được kiểm tra trước pre-check.</li>
 * </ul>
 */
class QueueFullTest {

    private static final Gson GSON = new Gson();
    private static final HttpClient HTTP = HttpClient.newHttpClient();

    private static final int CAPACITY = 2;

    @TempDir
    Path tempDir;

    private final List<AutoCloseable> closeables = new ArrayList<>();

    @AfterEach
    void tearDown() {
        System.clearProperty("kv.replicaQueueCapacity");
        for (AutoCloseable closeable : closeables) {
            try {
                closeable.close();
            } catch (Exception ignored) {
                // bỏ qua
            }
        }
        closeables.clear();
    }

    // ---------------------------------------------------------------- TC-QF-01

    @Test
    void queueDay_thiPutTra503_vaKhongCapVersionKhongGhiWal() throws Exception {
        BlockingReplica replica = blockingReplica();
        int port = freePort();
        startPrimary(port, List.of(replica.url()));

        assertEquals(200, put(port, "{\"key\":\"k1\",\"value\":\"v1\"}").statusCode());
        awaitQueueSize(port, 0);                       // worker đã rút entry ra để gửi (đang bị chặn)
        assertEquals(200, put(port, "{\"key\":\"k2\",\"value\":\"v2\"}").statusCode());
        assertEquals(200, put(port, "{\"key\":\"k3\",\"value\":\"v3\"}").statusCode());

        HttpResponse<String> rejected = put(port, "{\"key\":\"k4\",\"value\":\"v4\"}");

        assertEquals(503, rejected.statusCode());
        Map<?, ?> body = GSON.fromJson(rejected.body(), Map.class);
        assertEquals("REPLICATION_QUEUE_FULL", body.get("error"));
        assertEquals(false, body.get("durable"),
                "Bi tu choi truoc khi cap version nen khong co entry nao duoc bao la ben vung");
        assertEquals(1, ((List<?>) body.get("replicas")).size(),
                "Body loi phai chi ra dung backup dang day");

        Map<?, ?> wal = getJson("http://127.0.0.1:" + port + "/api/wal");
        assertEquals(3, intOf(wal.get("currentVersion")),
                "Write bi tu choi khong duoc tieu version (se tao lo hong version)");
        assertEquals(3, intOf(wal.get("walLength")),
                "Write bi tu choi khong duoc ghi them dong WAL");
    }

    // ---------------------------------------------------------------- TC-QF-02

    @Test
    void queueDay_thiDeleteCungTra503() throws Exception {
        BlockingReplica replica = blockingReplica();
        int port = freePort();
        startPrimary(port, List.of(replica.url()));

        assertEquals(200, put(port, "{\"key\":\"k1\",\"value\":\"v1\"}").statusCode());
        awaitQueueSize(port, 0);
        assertEquals(200, put(port, "{\"key\":\"k2\",\"value\":\"v2\"}").statusCode());
        assertEquals(200, put(port, "{\"key\":\"k3\",\"value\":\"v3\"}").statusCode());

        HttpResponse<String> rejected = postJson(deleteUrl(port), "{\"key\":\"k1\"}");

        assertEquals(503, rejected.statusCode());
        Map<?, ?> body = GSON.fromJson(rejected.body(), Map.class);
        assertEquals("REPLICATION_QUEUE_FULL", body.get("error"));
        assertEquals(false, body.get("durable"));

        Map<?, ?> wal = getJson("http://127.0.0.1:" + port + "/api/wal");
        assertEquals(3, intOf(wal.get("currentVersion")), "Tombstone bi tu choi khong duoc cap version");
        assertEquals(3, intOf(wal.get("walLength")));
    }

    // ---------------------------------------------------------------- TC-QF-03

    @Test
    void motBackupDay_thiBackupConChoCungKhongNhanEntry() throws Exception {
        BlockingReplica full = blockingReplica();
        BlockingReplica healthy = healthyReplica();
        int port = freePort();
        startPrimary(port, List.of(full.url(), healthy.url()));

        assertEquals(200, put(port, "{\"key\":\"k1\",\"value\":\"v1\"}").statusCode());
        awaitQueueSize(port, 0);                       // cả hai worker đã rút entry 1
        assertEquals(200, put(port, "{\"key\":\"k2\",\"value\":\"v2\"}").statusCode());
        assertEquals(200, put(port, "{\"key\":\"k3\",\"value\":\"v3\"}").statusCode());

        assertEquals(503, put(port, "{\"key\":\"k4\",\"value\":\"v4\"}").statusCode());

        // Backup còn chỗ phải KHÔNG nhận v4: nếu nhận, backup kia thiếu v4 -> lỗ hổng version.
        awaitTrue(() -> healthy.versions().equals(List.of(1L, 2L, 3L)), 5_000,
                "Backup con cho phai chi nhan v1..v3, thuc te: " + healthy.versions());
        assertEquals(List.of(), full.versions(),
                "Backup day dang bi chan nen chua ACK entry nao, va khong duoc nhan v4");
    }

    // ---------------------------------------------------------------- TC-QF-04

    @Test
    void drainXongThiWriteDuocNhanLaiVaVersionLienMach() throws Exception {
        BlockingReplica replica = blockingReplica();
        int port = freePort();
        startPrimary(port, List.of(replica.url()));

        assertEquals(200, put(port, "{\"key\":\"k1\",\"value\":\"v1\"}").statusCode());
        awaitQueueSize(port, 0);
        assertEquals(200, put(port, "{\"key\":\"k2\",\"value\":\"v2\"}").statusCode());
        assertEquals(200, put(port, "{\"key\":\"k3\",\"value\":\"v3\"}").statusCode());
        assertEquals(503, put(port, "{\"key\":\"k4\",\"value\":\"v4\"}").statusCode());

        replica.unblock();

        awaitTrue(() -> {
            try {
                return queueSize(port, 0) == 0 && lastAckedVersion(port, 0) == 3L;
            } catch (Exception e) {
                return false;
            }
        }, 10_000, "Queue phai drain het va ACK du v1..v3");

        HttpResponse<String> accepted = put(port, "{\"key\":\"k4\",\"value\":\"v4\"}");
        assertEquals(200, accepted.statusCode(), "Queue con cho thi phai nhan write lai");
        assertEquals(4, intOf(GSON.fromJson(accepted.body(), Map.class).get("version")),
                "Version phai lien mach: write bi tu choi truoc do khong duoc tieu v4");
    }

    // ---------------------------------------------------------------- TC-QF-05

    @Test
    void dedupDuocKiemTraTruocPreCheck() throws Exception {
        BlockingReplica replica = blockingReplica();
        int port = freePort();
        startPrimary(port, List.of(replica.url()));

        assertEquals(200, put(port, "{\"key\":\"k1\",\"value\":\"v1\",\"requestId\":\"r1\"}").statusCode());
        awaitQueueSize(port, 0);
        assertEquals(200, put(port, "{\"key\":\"k2\",\"value\":\"v2\",\"requestId\":\"r2\"}").statusCode());
        assertEquals(200, put(port, "{\"key\":\"k3\",\"value\":\"v3\",\"requestId\":\"r3\"}").statusCode());

        // Queue da day (1 entry in-flight + 2 trong queue, capacity=2): write moi bi tu choi.
        HttpResponse<String> rejected = put(port, "{\"key\":\"k4\",\"value\":\"v4\",\"requestId\":\"r4\"}");
        assertEquals(503, rejected.statusCode());

        // Retry requestId da thanh cong -> tra version cu, KHONG bi 503.
        HttpResponse<String> dedup = put(port, "{\"key\":\"k1\",\"value\":\"v1\",\"requestId\":\"r1\"}");
        assertEquals(200, dedup.statusCode(), "Dedup phai chay truoc pre-check queue");
        Map<?, ?> dedupBody = GSON.fromJson(dedup.body(), Map.class);
        assertEquals(1, intOf(dedupBody.get("version")));
        assertEquals(true, dedupBody.get("dedup"));

        // requestId cua write bi tu choi khong duoc ghi vao dedup (khong co version nao ca).
        HttpResponse<String> retryRejected = put(port, "{\"key\":\"k4\",\"value\":\"v4\",\"requestId\":\"r4\"}");
        assertEquals(503, retryRejected.statusCode(),
                "requestId bi tu choi chua co version -> lan sau van phai qua pre-check, khong duoc tra 200");
    }

    // ---------------------------------------------------------------- TC-QF-06

    @Test
    void statusBaoQueueCapacityVaStateFull() throws Exception {
        BlockingReplica replica = blockingReplica();
        int port = freePort();
        startPrimary(port, List.of(replica.url()));

        assertEquals(200, put(port, "{\"key\":\"k1\",\"value\":\"v1\"}").statusCode());
        awaitQueueSize(port, 0);
        assertEquals(200, put(port, "{\"key\":\"k2\",\"value\":\"v2\"}").statusCode());
        assertEquals(200, put(port, "{\"key\":\"k3\",\"value\":\"v3\"}").statusCode());

        Map<?, ?> status = getJson("http://127.0.0.1:" + port + "/api/status");
        Map<?, ?> replication = (Map<?, ?>) status.get("replication");
        assertEquals(CAPACITY, intOf(replication.get("queueCapacity")));
        assertEquals(false, replication.get("writeAccepted"));

        Map<?, ?> replicaStats = (Map<?, ?>) ((List<?>) replication.get("replicas")).get(0);
        assertEquals("FULL", replicaStats.get("state"));
        assertEquals(CAPACITY, intOf(replicaStats.get("queueSize")));
        assertEquals(CAPACITY, intOf(replicaStats.get("queueCapacity")));
    }

    // ---------------------------------------------------------------- TC-QF-07

    @Test
    void capacityDocDuocTuSystemProperty() {
        assertEquals(ReplicaQueue.DEFAULT_CAPACITY, WriteCoordinator.resolveDefaultQueueCapacity());

        System.setProperty("kv.replicaQueueCapacity", "7");
        assertEquals(7, WriteCoordinator.resolveDefaultQueueCapacity());

        System.setProperty("kv.replicaQueueCapacity", "khong-phai-so");
        assertEquals(ReplicaQueue.DEFAULT_CAPACITY, WriteCoordinator.resolveDefaultQueueCapacity());
    }

    // ================================================================ helpers

    private void startPrimary(int port, List<String> replicas) throws Exception {
        Path wal = tempDir.resolve("wal-" + UUID.randomUUID() + ".jsonl");
        PrimaryServer primary = new PrimaryServer(port, replicas, wal, CAPACITY);
        primary.setWriteQuorum(1);
        primary.setReplicationTimeoutMillis(5_000L);
        primary.start();
        closeables.add(primary::stop);

        HttpResponse<String> mode = postJson(
                "http://127.0.0.1:" + port + "/api/mode?mode=ASYNC", "{}");
        assertEquals(200, mode.statusCode());
    }

    private BlockingReplica blockingReplica() throws IOException {
        BlockingReplica replica = new BlockingReplica(true);
        closeables.add(replica);
        return replica;
    }

    private BlockingReplica healthyReplica() throws IOException {
        BlockingReplica replica = new BlockingReplica(false);
        closeables.add(replica);
        return replica;
    }

    private static void awaitQueueSize(int port, int expected) {
        awaitTrue(() -> {
            try {
                return queueSize(port, 0) == expected;
            } catch (Exception e) {
                return false;
            }
        }, 5_000, "Queue phai co size=" + expected);
    }

    private static int queueSize(int port, int index) throws Exception {
        Map<?, ?> replication = (Map<?, ?>) getJson("http://127.0.0.1:" + port + "/api/status")
                .get("replication");
        Map<?, ?> stats = (Map<?, ?>) ((List<?>) replication.get("replicas")).get(index);
        return intOf(stats.get("queueSize"));
    }

    private static long lastAckedVersion(int port, int index) throws Exception {
        Map<?, ?> replication = (Map<?, ?>) getJson("http://127.0.0.1:" + port + "/api/status")
                .get("replication");
        Map<?, ?> stats = (Map<?, ?>) ((List<?>) replication.get("replicas")).get(index);
        return ((Number) stats.get("lastAckedVersion")).longValue();
    }

    private static HttpResponse<String> put(int port, String json) throws Exception {
        return postJson("http://127.0.0.1:" + port + "/api/put", json);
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

    private static Map<?, ?> getJson(String url) throws Exception {
        HttpRequest request = HttpRequest.newBuilder(URI.create(url)).GET().build();
        HttpResponse<String> res = HTTP.send(request,
                HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
        assertEquals(200, res.statusCode());
        return GSON.fromJson(res.body(), Map.class);
    }

    private static int intOf(Object value) {
        return ((Number) value).intValue();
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

    /**
     * Backup giả "treo": giữ request cho tới khi {@link #unblock()} hoặc đóng, để queue của
     * Primary đầy một cách xác định.
     */
    private static final class BlockingReplica implements AutoCloseable {
        private final HttpServer server;
        private final ExecutorService executor;
        private final List<Long> received = Collections.synchronizedList(new ArrayList<>());
        private final AtomicInteger attempts = new AtomicInteger();
        private final int port;

        private volatile boolean blocked;
        private volatile boolean closed;

        BlockingReplica(boolean blockedInitially) throws IOException {
            this.blocked = blockedInitially;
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

        /** Version đã ACK (mỗi version chỉ thêm một lần, sau khi hết bị chặn). */
        List<Long> versions() {
            synchronized (received) {
                return new ArrayList<>(received);
            }
        }

        int attempts() {
            return attempts.get();
        }

        void unblock() {
            blocked = false;
        }

        private void handle(HttpExchange exchange) throws IOException {
            attempts.incrementAndGet();
            String body;
            try (var in = exchange.getRequestBody()) {
                body = new String(in.readAllBytes(), StandardCharsets.UTF_8);
            }

            long deadline = System.nanoTime() + 60_000_000_000L;
            while (blocked && !closed && System.nanoTime() < deadline) {
                try {
                    Thread.sleep(10);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }

            KeyValueRecord record = GSON.fromJson(body, KeyValueRecord.class);
            if (record != null && !received.contains(record.getVersion())) {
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
            closed = true;
            server.stop(0);
            executor.shutdownNow();
        }
    }
}
