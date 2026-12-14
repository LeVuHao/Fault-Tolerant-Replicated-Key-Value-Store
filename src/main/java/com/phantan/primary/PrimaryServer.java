package com.phantan.primary;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.phantan.common.CatchUpRequest;
import com.phantan.common.CatchUpResponse;
import com.phantan.common.KeyValueRecord;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpServer;

import java.io.*;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.*;
import java.util.concurrent.*;

/**
 * [MODULE BẠN 1 PHỤ TRÁCH]
 * PrimaryServer - Node Chủ (Coordinator / Leader) chạy tại cổng 8001.
 *
 * Nhiệm vụ theo đề bài:
 * 1. Tiếp nhận mọi yêu cầu ghi PUT(key, value) và xóa DELETE(key) từ Client.
 * 2. Gán số Version tăng đơn điệu (Total Ordering).
 * 3. Điều phối nhân bản (Sync vs Async) sang 2 Backup Replicas.
 * 4. Duy trì Write-Ahead Log (WAL) và phục vụ API /api/catchup cho Bạn 2.
 */
public class PrimaryServer {
    private final int port;
    private final VersionCounter versionCounter;
    /** FN-12: luật thứ tự (epoch, seq) cho luồng ghi và replay WAL. */
    private final WriteOrderGuard orderGuard = new WriteOrderGuard();
    private final WriteCoordinator coordinator;
    private final Map<String, KeyValueRecord> storage;
    /** Số entry dedup tối đa (LRU). Mặc định 10.000; đổi qua -Dkv.dedupCapacity / KV_DEDUP_CAPACITY. */
    static final int DEFAULT_DEDUP_CAPACITY = 10_000;

    /** M4 — epoch mặc định khi không cấu hình. */
    static final long DEFAULT_EPOCH = 1L;

    private final Map<String, KeyValueRecord> dedup;
    private final int dedupCapacity;
    private final WalStore walStore;
    private final Gson gson;
    private final Object writeLock = new Object();

    /** Key hợp lệ theo PROTOCOL.md: [A-Za-z0-9_.:-]{1,128}. */
    private static final java.util.regex.Pattern KEY_PATTERN =
            java.util.regex.Pattern.compile("[A-Za-z0-9_.:-]{1,128}");

    private static boolean isInvalidKey(String key) {
        return key == null || !KEY_PATTERN.matcher(key).matches();
    }
    private HttpServer server;
    private final long startTimeMillis;

    /** M4 — epoch (nhiệm kỳ) của primary này; đọc từ {@code -Dkv.epoch} / {@code KV_EPOCH}. */
    private final long epoch;
    /** M4 — true khi biết có node khác giữ epoch cao hơn: mọi write trả 409 NOT_PRIMARY. */
    private volatile boolean fenced;

    public PrimaryServer(int port, List<String> replicaUrls) throws IOException {
        this(port, replicaUrls, Paths.get("data", "primary-wal.jsonl"));
    }

    public PrimaryServer(int port, List<String> replicaUrls, Path walPath) throws IOException {
        this(port, replicaUrls, walPath, WriteCoordinator.resolveDefaultQueueCapacity());
    }

    /**
     * @param replicaQueueCapacity sức chứa FIFO của mỗi backup; dùng cho test/demo QT-05 E1.
     *                             Production nên để constructor 3 tham số tự đọc
     *                             {@code -Dkv.replicaQueueCapacity} / {@code KV_REPLICA_QUEUE_CAPACITY}.
     */
    public PrimaryServer(int port, List<String> replicaUrls, Path walPath, int replicaQueueCapacity)
            throws IOException {
        this.port = port;
        this.versionCounter = new VersionCounter();
        this.coordinator = new WriteCoordinator(replicaUrls, replicaQueueCapacity);
        this.storage = new ConcurrentHashMap<>();
        this.dedupCapacity = resolveDedupCapacity();
        // LRU có giới hạn: mọi truy cập dedup đều nằm trong writeLock nên LinkedHashMap an toàn.
        this.dedup = new LinkedHashMap<>(16, 0.75f, true) {
            @Override
            protected boolean removeEldestEntry(Map.Entry<String, KeyValueRecord> eldest) {
                return size() > dedupCapacity;
            }
        };
        this.walStore = new WalStore(walPath);
        this.gson = new GsonBuilder().setPrettyPrinting().create();
        this.startTimeMillis = System.currentTimeMillis();
        this.epoch = resolveEpoch();
        // M4: backup từ chối entry vì epoch cũ (409) cũng là tín hiệu để tự fence.
        this.coordinator.setFencingListener(url ->
                markFenced("backup " + url + " tu choi entry (409 NOT_PRIMARY)"));
        replayWal();
    }

    /**
     * Nạp lại WAL khi khởi động: rebuild storage và nâng version lên max đã ghi.
     */
    private void replayWal() throws IOException {
        List<KeyValueRecord> records = walStore.replay();
        // FN-12: chỉ áp bản ghi mới hơn theo (epoch, seq); bản ghi cũ không được xoá dữ liệu mới.
        for (KeyValueRecord record : records) {
            VersionStamp stamp = new VersionStamp(record.getEpoch(), record.getVersion());
            if (!orderGuard.shouldApply(record.getKey(), stamp)) {
                orderGuard.onSkipped();
                System.err.printf("[WAL-ORDER] Bo qua entry cu %s key='%s' (da co %s)%n",
                        stamp, record.getKey(), orderGuard.getLastApplied());
                continue;
            }
            if (record.isDeleted()) {
                storage.remove(record.getKey());
            } else {
                storage.put(record.getKey(), record);
            }
            orderGuard.onApplied(record.getKey(), stamp);
        }
        // FN-10 (Tầng 2): rebuild dedup từ WAL để retry sau restart vẫn trả version cũ.
        // Records đã sort tăng dần theo version nên bản ghi mới nhất của mỗi requestId thắng.
        for (KeyValueRecord record : records) {
            String requestId = record.getRequestId();
            if (requestId != null && !requestId.isBlank()) {
                dedup.put(requestId, record);
            }
        }

        long maxVersion = walStore.getMaxVersion();
        versionCounter.advanceTo(maxVersion);
        System.out.printf("[WAL-REPLAY] Da nap %d entry tu %s, version hien tai v%d%n",
                records.size(), walStore.getWalFile(), maxVersion);
    }

    /**
     * M4 — epoch mặc định là 1 (theo ví dụ {@code PROTOCOL.md}).
     * Đọc {@code -Dkv.epoch=N} hoặc {@code KV_EPOCH}; giá trị ≤ 0 hoặc sai thì dùng mặc định.
     */
    static long resolveEpoch() {
        String raw = System.getProperty("kv.epoch");
        if (raw == null || raw.isBlank()) {
            raw = System.getenv("KV_EPOCH");
        }
        if (raw == null || raw.isBlank()) {
            return DEFAULT_EPOCH;
        }
        try {
            long value = Long.parseLong(raw.trim());
            return value > 0 ? value : DEFAULT_EPOCH;
        } catch (NumberFormatException e) {
            return DEFAULT_EPOCH;
        }
    }

    /** Epoch (nhiệm kỳ) hiện tại của primary này. */
    public long getEpoch() {
        return epoch;
    }

    /** true khi primary đã bị fence: không nhận write nữa, chỉ trả {@code 409 NOT_PRIMARY}. */
    public boolean isFenced() {
        return fenced;
    }

    /** Đánh dấu bị fence. Chỉ log lần đầu để không làm ngập log retry. */
    void markFenced(String reason) {
        if (!fenced) {
            fenced = true;
            System.err.printf("[FENCING] Primary bi fence (epoch=%d): %s%n", epoch, reason);
        }
    }

    /**
     * M4 — hỏi {@code GET /role} của từng backup khi khởi động (BR-26).
     *
     * <p>Backup nào trả epoch cao hơn epoch của mình thì primary này bị fence.
     * Backup không trả lời hoặc không có {@code /role} thì bỏ qua (không fence),
     * để hệ thống cũ vẫn chạy được.</p>
     */
    void probeBackupEpochs() {
        for (String replicaUrl : coordinator.getReplicaUrls()) {
            Long remoteEpoch = fetchRemoteEpoch(replicaUrl);
            if (remoteEpoch != null && remoteEpoch > epoch) {
                markFenced("backup " + replicaUrl + " co epoch " + remoteEpoch + " > " + epoch);
            }
        }
    }

    /** @return epoch của node từ xa, hoặc null nếu không đọc được {@code /role}. */
    private Long fetchRemoteEpoch(String baseUrl) {
        java.net.HttpURLConnection conn = null;
        try {
            conn = (java.net.HttpURLConnection)
                    java.net.URI.create(baseUrl + "/role").toURL().openConnection();
            conn.setRequestMethod("GET");
            conn.setConnectTimeout(500);
            conn.setReadTimeout(500);
            if (conn.getResponseCode() != 200) {
                return null;
            }
            String body = new String(conn.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
            Map<?, ?> role = gson.fromJson(body, Map.class);
            Object remoteEpoch = role != null ? role.get("epoch") : null;
            return remoteEpoch instanceof Number ? ((Number) remoteEpoch).longValue() : null;
        } catch (Exception e) {
            return null;
        } finally {
            if (conn != null) {
                conn.disconnect();
            }
        }
    }

    /** Body lỗi chuẩn khi primary đã bị fence (M4, BR-28). */
    /**
     * Hợp đồng README §3.1 — thời gian xử lý một request, tính từ lúc handler bắt đầu.
     *
     * <p>Trả về số ms với 3 chữ số thập phân để đối chiếu SYNC vs ASYNC. Dùng
     * {@link System#nanoTime()} nên không bị lệch đồng hồ; không dùng cho việc sắp thứ tự.</p>
     */
    private static double elapsedMillis(long startNanos) {
        return Math.round((System.nanoTime() - startNanos) / 1000.0) / 1000.0;
    }

    private String buildNotPrimaryError() {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("success", false);
        body.put("error", "NOT_PRIMARY");
        body.put("message", "Node nay khong con la primary (bi fence boi epoch cao hon)");
        body.put("epoch", epoch);
        return gson.toJson(body);
    }

    /** Đọc sức chứa dedup từ property/env; giá trị sai hoặc ≤ 0 thì về mặc định. */
    static int resolveDedupCapacity() {
        String raw = System.getProperty("kv.dedupCapacity");
        if (raw == null || raw.isBlank()) {
            raw = System.getenv("KV_DEDUP_CAPACITY");
        }
        if (raw == null || raw.isBlank()) {
            return DEFAULT_DEDUP_CAPACITY;
        }
        try {
            int value = Integer.parseInt(raw.trim());
            return value > 0 ? value : DEFAULT_DEDUP_CAPACITY;
        } catch (NumberFormatException e) {
            return DEFAULT_DEDUP_CAPACITY;
        }
    }

    public void start() throws IOException {
        server = HttpServer.create(new InetSocketAddress(port), 0);
        server.setExecutor(Executors.newCachedThreadPool());

        server.createContext("/api/put", new PutHandler());
        server.createContext("/api/delete", new DeleteHandler());
        server.createContext("/api/get", new GetHandler());
        server.createContext("/api/catchup", new CatchUpServiceHandler());
        server.createContext("/api/status", new StatusHandler());
        server.createContext("/api/wal", new WalDumpHandler());
        server.createContext("/api/mode", new ReplicationModeHandler());
        server.createContext("/api/clear", new ClearHandler());
        // M1: hop dong PROTOCOL.md v1 - SV2/SV3 hoi role va liveness.
        server.createContext("/role", new RoleHandler());
        server.createContext("/health", new HealthHandler());

        server.start();

        // M4: hoi /role cua cac backup de biet minh con la primary hay bi fence.
        probeBackupEpochs();

        System.out.println("======================================================================");
        System.out.printf("  [PRIMARY NODE] DANG CHAY TAI PORT %d%n", port);
        System.out.printf("  - Epoch: %d%s%n", epoch, fenced ? " (DANG BI FENCE)" : "");
        System.out.printf("  - Che do Replication mac dinh: %s%n", coordinator.getCurrentMode());
        System.out.printf("  - So ACK toi thieu (W): %d / %d backup%n",
                coordinator.getWriteQuorum(), coordinator.getReplicaUrls().size());
        System.out.println("  - Replication: 1 FIFO queue + 1 worker cho moi backup (FN-09)");
        System.out.printf("  - WAL file: %s%n", walStore.getWalFile());
        System.out.printf("  - Version hien tai: v%d%n", versionCounter.getCurrentVersion());
        System.out.println("======================================================================");
    }

    public void stop() {
        if (server != null) {
            server.stop(0);
        }
        coordinator.shutdown();
    }

    /** Cho phép test/demo đổi W mà không cần sửa protocol. */
    public void setWriteQuorum(int writeQuorum) {
        coordinator.setWriteQuorum(writeQuorum);
    }

    /** Cho phép test rút ngắn thời gian chờ ACK. */
    public void setReplicationTimeoutMillis(long millis) {
        coordinator.setReplicationTimeoutMillis(millis);
    }

    public int getWriteQuorum() {
        return coordinator.getWriteQuorum();
    }

    /**
     * Body lỗi chuẩn khi SYNC không đủ W ACK.
     * {@code durable=true} nghĩa là entry vẫn nằm trong WAL để backup catch-up.
     */
    private String buildQuorumError(KeyValueRecord record, ReplicationResult replication) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("success", false);
        body.put("error", "WRITE_QUORUM_NOT_REACHED");
        body.put("message", "Khong du backup xac nhan (ACK)");
        body.put("key", record.getKey());
        body.put("version", record.getVersion());
        body.put("ackedReplicas", replication.getAckCount());
        body.put("requiredQuorum", replication.getRequiredAcks());
        body.put("replicaCount", replication.getReplicaCount());
        body.put("durable", true);
        return gson.toJson(body);
    }

    /**
     * QT-05 E1 (phương án B): body lỗi khi không backup nào còn chỗ trong FIFO.
     *
     * <p>{@code durable=false} vì write bị từ chối <b>trước</b> khi cấp version và ghi WAL:
     * không có entry nào được tạo, không có lỗ hổng version, client retry an toàn.</p>
     */
    private String buildQueueFullError() {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("success", false);
        body.put("error", "REPLICATION_QUEUE_FULL");
        body.put("message", "Hang doi replication cua backup da day; write bi tu choi truoc khi cap version");
        body.put("durable", false);
        body.put("replicas", coordinator.fullReplicas());
        return gson.toJson(body);
    }

    private class PutHandler implements HttpHandler {
        @Override
        public void handle(HttpExchange exchange) throws IOException {
            addCorsHeaders(exchange);
            if ("OPTIONS".equalsIgnoreCase(exchange.getRequestMethod())) {
                sendResponse(exchange, 204, "");
                return;
            }

            // Hợp đồng README §3.1: trả latencyMs để đối chiếu SYNC vs ASYNC.
            long startNanos = System.nanoTime();
            String body = readRequestBody(exchange);
            Map<String, String> payload = gson.fromJson(body, Map.class);
            if (payload == null || !payload.containsKey("key") || !payload.containsKey("value")) {
                sendResponse(exchange, 400, "{\"error\": \"Yeu cau co 'key' va 'value'\"}");
                return;
            }

            String key = payload.get("key");
            String value = payload.get("value");
            String requestId = payload.get("requestId");

            if (isInvalidKey(key)) {
                sendResponse(exchange, 400, "{\"error\": \"BAD_REQUEST\", \"message\": \"Key khong hop le\"}");
                return;
            }

            if (fenced) {
                sendResponse(exchange, 409, buildNotPrimaryError());
                return;
            }

            KeyValueRecord record;
            PendingReplication pending;
            synchronized (writeLock) {
                // Dedup: client retry cung requestId -> tra lai version cu, khong cap seq moi.
                if (requestId != null && !requestId.isBlank()) {
                    KeyValueRecord existing = dedup.get(requestId);
                    if (existing != null) {
                        Map<String, Object> resp = new HashMap<>();
                        resp.put("success", true);
                        resp.put("key", existing.getKey());
                        resp.put("value", existing.getValue());
                        resp.put("version", existing.getVersion());
                        resp.put("timestamp", existing.getTimestamp());
                        resp.put("replicationMode", "DEDUP");
                        resp.put("dedup", true);
                        resp.put("ackedReplicas", 0);
                        resp.put("requiredQuorum", coordinator.getWriteQuorum());
                        resp.put("latencyMs", elapsedMillis(startNanos));
                        sendResponse(exchange, 200, gson.toJson(resp));
                        return;
                    }
                }

                // QT-05 E1 (phuong an B): queue day -> tu choi TRUOC khi cap version/ghi WAL.
                // Check trong writeLock nen ket qua chinh xac (khong co enqueue nao chen vao).
                if (!coordinator.hasCapacityForWrite()) {
                    sendResponse(exchange, 503, buildQueueFullError());
                    return;
                }

                long newVersion = versionCounter.nextVersion();
                // FN-12: write phải đi tới, không được lùi (vd: WAL có epoch 2 mà config epoch 1).
                VersionStamp stamp = new VersionStamp(epoch, newVersion);
                if (!orderGuard.shouldApply(key, stamp)) {
                    markFenced("write " + stamp + " cu hon " + orderGuard.getLastApplied() + " trong WAL");
                    sendResponse(exchange, 409, buildNotPrimaryError());
                    return;
                }
                record = new KeyValueRecord(key, value, newVersion, System.currentTimeMillis(), false, requestId, epoch);

                // WAL phai xuong dia truoc khi cap nhat state va tra client.
                try {
                    walStore.append(record);
                } catch (IOException e) {
                    System.err.printf("[WAL-ERROR] Khong ghi duoc PUT key='%s': %s%n", key, e.getMessage());
                    sendResponse(exchange, 500, "{\"error\": \"Khong ghi duoc WAL\"}");
                    return;
                }

                // Luu vao dedup map ngay sau khi WAL duoc fsync, truoc khi tra client.
                if (requestId != null && !requestId.isBlank()) {
                    dedup.put(requestId, record);
                }

                storage.put(key, record);
                orderGuard.onApplied(key, stamp);

                // BR-15: xep vao FIFO cua tung backup NGAY TRONG lock de thu tu queue
                // trung thu tu version. Cho ACK thi de ngoai lock (ben duoi).
                pending = coordinator.begin(record);
            }

            // SYNC: chờ đủ W ACK ngoài lock -> nhiều client có thể chờ song song.
            ReplicationResult replication = coordinator.await(pending);

            // BR-13: SYNC thiếu W ACK -> 503; entry vẫn nằm trong WAL (không mất dữ liệu).
            if (replication.isSynchronous() && !replication.isQuorumReached()) {
                sendResponse(exchange, 503, buildQuorumError(record, replication));
                return;
            }

            Map<String, Object> resp = new HashMap<>();
            resp.put("success", true);
            resp.put("key", record.getKey());
            resp.put("value", record.getValue());
            resp.put("version", record.getVersion());
            resp.put("timestamp", record.getTimestamp());
            resp.put("replicationMode", coordinator.getCurrentMode().name());
            resp.put("ackedReplicas", replication.getAckCount());
            resp.put("requiredQuorum", replication.getRequiredAcks());
            resp.put("latencyMs", elapsedMillis(startNanos));

            sendResponse(exchange, 200, gson.toJson(resp));
        }
    }

    private class DeleteHandler implements HttpHandler {
        @Override
        public void handle(HttpExchange exchange) throws IOException {
            addCorsHeaders(exchange);
            if ("OPTIONS".equalsIgnoreCase(exchange.getRequestMethod())) {
                sendResponse(exchange, 204, "");
                return;
            }

            // Hợp đồng README §3.1: trả latencyMs để đối chiếu SYNC vs ASYNC.
            long startNanos = System.nanoTime();
            String body = readRequestBody(exchange);
            Map<String, String> payload = gson.fromJson(body, Map.class);
            String key = (payload != null) ? payload.get("key") : null;
            String requestId = (payload != null) ? payload.get("requestId") : null;

            if (isInvalidKey(key)) {
                sendResponse(exchange, 400, "{\"error\": \"BAD_REQUEST\", \"message\": \"Key khong hop le\"}");
                return;
            }

            if (fenced) {
                sendResponse(exchange, 409, buildNotPrimaryError());
                return;
            }

            KeyValueRecord record;
            PendingReplication pending;
            synchronized (writeLock) {
                // Dedup: client retry cung requestId -> tra lai version cu, khong cap seq moi.
                if (requestId != null && !requestId.isBlank()) {
                    KeyValueRecord existing = dedup.get(requestId);
                    if (existing != null) {
                        Map<String, Object> resp = new HashMap<>();
                        resp.put("success", true);
                        resp.put("key", existing.getKey());
                        resp.put("version", existing.getVersion());
                        resp.put("isDeleted", existing.isDeleted());
                        resp.put("timestamp", existing.getTimestamp());
                        resp.put("replicationMode", "DEDUP");
                        resp.put("dedup", true);
                        resp.put("ackedReplicas", 0);
                        resp.put("requiredQuorum", coordinator.getWriteQuorum());
                        resp.put("latencyMs", elapsedMillis(startNanos));
                        sendResponse(exchange, 200, gson.toJson(resp));
                        return;
                    }
                }

                // QT-05 E1 (phuong an B): tombstone cung bi tu choi truoc khi cap version.
                if (!coordinator.hasCapacityForWrite()) {
                    sendResponse(exchange, 503, buildQueueFullError());
                    return;
                }

                long newVersion = versionCounter.nextVersion();
                VersionStamp stamp = new VersionStamp(epoch, newVersion);
                if (!orderGuard.shouldApply(key, stamp)) {
                    markFenced("tombstone " + stamp + " cu hon " + orderGuard.getLastApplied() + " trong WAL");
                    sendResponse(exchange, 409, buildNotPrimaryError());
                    return;
                }
                record = new KeyValueRecord(key, null, newVersion, System.currentTimeMillis(), true, requestId, epoch);

                // Tombstone phải xuống WAL trước khi xoá khỏi state.
                try {
                    walStore.append(record);
                } catch (IOException e) {
                    System.err.printf("[WAL-ERROR] Khong ghi duoc DELETE key='%s': %s%n", key, e.getMessage());
                    sendResponse(exchange, 500, "{\"error\": \"Khong ghi duoc WAL\"}");
                    return;
                }

                // Luu vao dedup map ngay sau khi WAL duoc fsync, truoc khi tra client.
                if (requestId != null && !requestId.isBlank()) {
                    dedup.put(requestId, record);
                }

                storage.remove(key);
                orderGuard.onApplied(key, stamp);

                // BR-15: tombstone cung phai gui dung thu tu trong FIFO tung backup.
                pending = coordinator.begin(record);
            }

            ReplicationResult replication = coordinator.await(pending);

            // BR-13: SYNC thiếu W ACK -> 503; tombstone vẫn nằm trong WAL.
            if (replication.isSynchronous() && !replication.isQuorumReached()) {
                sendResponse(exchange, 503, buildQuorumError(record, replication));
                return;
            }

            Map<String, Object> resp = new HashMap<>();
            resp.put("success", true);
            resp.put("key", key);
            resp.put("version", record.getVersion());
            resp.put("isDeleted", true);
            resp.put("ackedReplicas", replication.getAckCount());
            resp.put("requiredQuorum", replication.getRequiredAcks());
            resp.put("latencyMs", elapsedMillis(startNanos));

            sendResponse(exchange, 200, gson.toJson(resp));
        }
    }

    private class GetHandler implements HttpHandler {
        @Override
        public void handle(HttpExchange exchange) throws IOException {
            addCorsHeaders(exchange);
            if ("OPTIONS".equalsIgnoreCase(exchange.getRequestMethod())) {
                sendResponse(exchange, 204, "");
                return;
            }

            Map<String, String> query = parseQuery(exchange.getRequestURI().getQuery());
            String key = query.get("key");
            if (isInvalidKey(key)) {
                sendResponse(exchange, 400, "{\"error\": \"BAD_REQUEST\", \"message\": \"Key khong hop le\"}");
                return;
            }

            KeyValueRecord record = storage.get(key);
            if (record == null || record.isDeleted()) {
                Map<String, Object> notFound = new HashMap<>();
                notFound.put("key", key);
                notFound.put("found", false);
                notFound.put("nodeVersion", versionCounter.getCurrentVersion());
                sendResponse(exchange, 404, gson.toJson(notFound));
                return;
            }

            Map<String, Object> resp = new HashMap<>();
            resp.put("key", record.getKey());
            resp.put("value", record.getValue());
            resp.put("version", record.getVersion());
            resp.put("timestamp", record.getTimestamp());
            resp.put("found", true);
            resp.put("nodeVersion", versionCounter.getCurrentVersion());
            sendResponse(exchange, 200, gson.toJson(resp));
        }
    }

    private class CatchUpServiceHandler implements HttpHandler {
        @Override
        public void handle(HttpExchange exchange) throws IOException {
            addCorsHeaders(exchange);
            if ("OPTIONS".equalsIgnoreCase(exchange.getRequestMethod())) {
                sendResponse(exchange, 204, "");
                return;
            }

            String body = readRequestBody(exchange);
            CatchUpRequest req = gson.fromJson(body, CatchUpRequest.class);

            if (req == null) {
                sendResponse(exchange, 400, "{\"error\": \"Body CatchUpRequest khong hop le\"}");
                return;
            }

            long fromVersion = req.getFromVersion();
            long currentPrimaryVersion = versionCounter.getCurrentVersion();

            List<KeyValueRecord> missingRecords;
            try {
                missingRecords = walStore.getEntriesAfter(fromVersion);
            } catch (IOException e) {
                System.err.printf("[WAL-ERROR] Khong doc duoc WAL cho catch-up: %s%n", e.getMessage());
                sendResponse(exchange, 500, "{\"error\": \"Khong doc duoc WAL\"}");
                return;
            }

            if (req.getTargetVersion() > 0) {
                missingRecords.removeIf(record -> record.getVersion() > req.getTargetVersion());
            }

            CatchUpResponse resp = new CatchUpResponse(req.getReplicaId(), fromVersion, currentPrimaryVersion, missingRecords);
            sendResponse(exchange, 200, gson.toJson(resp));
        }
    }

    private class ReplicationModeHandler implements HttpHandler {
        @Override
        public void handle(HttpExchange exchange) throws IOException {
            addCorsHeaders(exchange);
            if ("OPTIONS".equalsIgnoreCase(exchange.getRequestMethod())) {
                sendResponse(exchange, 204, "");
                return;
            }

            Map<String, String> query = parseQuery(exchange.getRequestURI().getQuery());
            String modeStr = query.get("mode");
            if (modeStr != null) {
                if ("ASYNC".equalsIgnoreCase(modeStr)) {
                    coordinator.setCurrentMode(WriteCoordinator.Mode.ASYNC);
                } else {
                    coordinator.setCurrentMode(WriteCoordinator.Mode.SYNC);
                }
            }

            Map<String, Object> resp = new HashMap<>();
            resp.put("mode", coordinator.getCurrentMode().name());
            sendResponse(exchange, 200, gson.toJson(resp));
        }
    }

    private class StatusHandler implements HttpHandler {
        @Override
        public void handle(HttpExchange exchange) throws IOException {
            addCorsHeaders(exchange);
            if ("OPTIONS".equalsIgnoreCase(exchange.getRequestMethod())) {
                sendResponse(exchange, 204, "");
                return;
            }

            long uptime = (System.currentTimeMillis() - startTimeMillis) / 1000;

            Map<String, Object> status = new LinkedHashMap<>();
            status.put("nodeId", "primary-1");
            status.put("role", "PRIMARY");
            status.put("port", port);
            status.put("state", fenced ? "FENCED" : "ONLINE");
            status.put("epoch", epoch);
            status.put("fenced", fenced);
            status.put("currentVersion", versionCounter.getCurrentVersion());
            // FN-12: stamp (epoch, seq) moi nhat da ap vao state + so entry bi bo qua.
            status.put("lastEpochSeq", orderGuard.getLastApplied().toString());
            status.put("orderSkipped", orderGuard.getSkipped());
            status.put("totalKeys", storage.size());
            status.put("simulatedDelayMs", 0);
            status.put("uptimeSeconds", uptime);

            // FN-09: số liệu FIFO queue + retry của từng backup (BR-15/BR-17/BR-18).
            Map<String, Object> replication = new LinkedHashMap<>();
            replication.put("mode", coordinator.getCurrentMode().name());
            replication.put("writeQuorum", coordinator.getWriteQuorum());
            replication.put("replicaCount", coordinator.getReplicaUrls().size());
            // QT-05 E1: suc chua FIFO moi backup + pre-check all-or-nothing truoc khi cap version.
            replication.put("queueCapacity", coordinator.getReplicaQueueCapacity());
            replication.put("writeAccepted", coordinator.hasCapacityForWrite());
            replication.put("replicas", coordinator.getReplicaStats());
            status.put("replication", replication);

            sendResponse(exchange, 200, gson.toJson(status));
        }
    }

    private class WalDumpHandler implements HttpHandler {
        @Override
        public void handle(HttpExchange exchange) throws IOException {
            addCorsHeaders(exchange);
            if ("OPTIONS".equalsIgnoreCase(exchange.getRequestMethod())) {
                sendResponse(exchange, 204, "");
                return;
            }

            Map<String, Object> resp = new HashMap<>();
            resp.put("currentVersion", versionCounter.getCurrentVersion());
            try {
                List<KeyValueRecord> entries = walStore.getAll();
                resp.put("walLength", entries.size());
                resp.put("walEntries", entries);
                resp.put("walFile", walStore.getWalFile().toString());
            } catch (IOException e) {
                resp.put("error", "Khong doc duoc WAL");
                sendResponse(exchange, 500, gson.toJson(resp));
                return;
            }
            sendResponse(exchange, 200, gson.toJson(resp));
        }
    }

    private class ClearHandler implements HttpHandler {
        @Override
        public void handle(HttpExchange exchange) throws IOException {
            addCorsHeaders(exchange);
            try {
                synchronized (writeLock) {
                    // Xoá WAL TRƯỚC: nếu lỗi thì chưa được đụng vào state RAM.
                    walStore.clear();
                    storage.clear();
                    dedup.clear();
                    versionCounter.reset();
                    orderGuard.reset();
                }
            } catch (IOException e) {
                System.err.printf("[WAL-ERROR] Khong xoa duoc WAL: %s%n", e.getMessage());
                sendResponse(exchange, 500, "{\"error\": \"Khong xoa duoc WAL\"}");
                return;
            }
            sendResponse(exchange, 200, "{\"status\": \"OK\", \"message\": \"Da reset Primary ve v0\"}");
        }
    }

    /**
     * GET /role — node nay la primary hay backup (PROTOCOL.md v1).
     *
     * <p>{@code epoch} hien la 0 vi M4 (fencing) chua lam; khi lam M4 se lay epoch that.
     * {@code lastSeq} la version da cap gan nhat.</p>
     */
    private class RoleHandler implements HttpHandler {
        @Override
        public void handle(HttpExchange exchange) throws IOException {
            addCorsHeaders(exchange);
            if ("OPTIONS".equalsIgnoreCase(exchange.getRequestMethod())) {
                sendResponse(exchange, 204, "");
                return;
            }

            Map<String, Object> resp = new LinkedHashMap<>();
            resp.put("role", "PRIMARY");
            resp.put("nodeId", "primary-1");
            resp.put("port", port);
            resp.put("epoch", epoch);
            resp.put("fenced", fenced);
            resp.put("lastSeq", versionCounter.getCurrentVersion());
            sendResponse(exchange, 200, gson.toJson(resp));
        }
    }

    /**
     * GET /health — liveness cua tien trinh.
     *
     * <p>Khong duoc kiem tra trang thai replication: khi backup chet hoac primary bi
     * fence thi endpoint nay van phai tra 200 (TC-12-03).</p>
     */
    private class HealthHandler implements HttpHandler {
        @Override
        public void handle(HttpExchange exchange) throws IOException {
            addCorsHeaders(exchange);
            if ("OPTIONS".equalsIgnoreCase(exchange.getRequestMethod())) {
                sendResponse(exchange, 204, "");
                return;
            }

            Map<String, Object> resp = new LinkedHashMap<>();
            resp.put("status", "UP");
            resp.put("role", "PRIMARY");
            resp.put("currentVersion", versionCounter.getCurrentVersion());
            resp.put("uptimeSeconds", (System.currentTimeMillis() - startTimeMillis) / 1000);
            sendResponse(exchange, 200, gson.toJson(resp));
        }
    }

    private void addCorsHeaders(HttpExchange exchange) {
        exchange.getResponseHeaders().set("Access-Control-Allow-Origin", "*");
        exchange.getResponseHeaders().set("Access-Control-Allow-Methods", "GET, POST, OPTIONS");
        exchange.getResponseHeaders().set("Access-Control-Allow-Headers", "Content-Type, Authorization");
    }

    private void sendResponse(HttpExchange exchange, int statusCode, String responseBody) throws IOException {
        byte[] bytes = responseBody.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "application/json; charset=UTF-8");
        exchange.sendResponseHeaders(statusCode, bytes.length);
        try (OutputStream os = exchange.getResponseBody()) {
            os.write(bytes);
            os.flush();
        }
    }

    private String readRequestBody(HttpExchange exchange) throws IOException {
        try (BufferedReader reader = new BufferedReader(new InputStreamReader(exchange.getRequestBody(), StandardCharsets.UTF_8))) {
            StringBuilder sb = new StringBuilder();
            String line;
            while ((line = reader.readLine()) != null) {
                sb.append(line);
            }
            return sb.toString();
        }
    }

    private Map<String, String> parseQuery(String query) {
        Map<String, String> result = new HashMap<>();
        if (query == null || query.isEmpty()) return result;
        String[] pairs = query.split("&");
        for (String pair : pairs) {
            int idx = pair.indexOf("=");
            try {
                if (idx > 0) {
                    result.put(URLDecoder.decode(pair.substring(0, idx), StandardCharsets.UTF_8.name()),
                            URLDecoder.decode(pair.substring(idx + 1), StandardCharsets.UTF_8.name()));
                }
            } catch (Exception ignored) {}
        }
        return result;
    }

    public static void main(String[] args) {
        int port = 8001;
        List<String> replicas = Arrays.asList("http://localhost:8002", "http://localhost:8003");
        try {
            PrimaryServer server = new PrimaryServer(port, replicas);
            server.start();
        } catch (Exception e) {
            e.printStackTrace();
        }
    }
}
