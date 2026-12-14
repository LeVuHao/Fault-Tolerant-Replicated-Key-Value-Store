package com.phantan.primary;

import com.google.gson.Gson;
import com.phantan.common.KeyValueRecord;

import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.io.Reader;
import java.net.HttpURLConnection;
import java.net.URI;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * [MODULE BẠN 1 PHỤ TRÁCH]
 * WriteCoordinator - Điều phối ghi dữ liệu và nhân bản (Sync vs Async Replication).
 *
 * Lý thuyết phân tán (Slide Lect06 - Consistency and Replication):
 * 1. Chế độ Đồng bộ (Synchronous / Eager Replication):
 *    - Gửi bản sao sang các Backup.
 *    - Chờ đủ W Backup phản hồi ACK thành công mới trả về kết quả cho Client.
 *    - Ưu điểm: Tính nhất quán mạnh (Strong Consistency).
 *    - Nhược điểm: Độ trễ (Latency) cao, phụ thuộc vào node chậm nhất.
 * 2. Chế độ Bất đồng bộ (Asynchronous / Lazy Replication):
 *    - Ghi vào Primary xong báo thành công ngay tức thì cho Client.
 *    - Đẩy bản sao ngầm trong luồng nền (Background thread).
 *
 * Quy tắc nghiệp vụ áp dụng (xem docs/sv1/business-flows.md QT-04/QT-05):
 * - BR-12: ACK = backup đã ghi + fsync, KHÔNG phải "đã nhận request".
 * - BR-13: Không trả thành công khi thiếu W ACK.
 * - BR-15: Gửi FIFO cho từng backup để không đảo thứ tự.
 * - BR-17: ASYNC vẫn giữ đúng thứ tự gửi.
 *
 * <p><b>FN-09 (2026-11-16):</b> mỗi backup có một {@link ReplicaQueue} riêng với đúng
 * một worker thread. Trước đây dùng chung {@code syncPool}/{@code asyncPool} nên hai entry
 * gửi tới cùng một backup có thể chạy song song và đảo thứ tự.</p>
 */
public class WriteCoordinator {

    public enum Mode { SYNC, ASYNC }

    /** Số ACK tối thiểu mặc định khi chạy SYNC. */
    public static final int DEFAULT_WRITE_QUORUM = 2;

    /** Thời gian chờ ACK mặc định (ms). */
    public static final long DEFAULT_TIMEOUT_MILLIS = 2000L;

    private static final String PROP_WRITE_QUORUM = "kv.writeQuorum";
    private static final String ENV_WRITE_QUORUM = "KV_WRITE_QUORUM";

    private static final String PROP_REPLICA_QUEUE_CAPACITY = "kv.replicaQueueCapacity";
    private static final String ENV_REPLICA_QUEUE_CAPACITY = "KV_REPLICA_QUEUE_CAPACITY";

    private volatile Mode currentMode = Mode.SYNC;
    private volatile int writeQuorum;
    private volatile long replicationTimeoutMillis = DEFAULT_TIMEOUT_MILLIS;

    private final List<String> replicaUrls;
    private final Map<String, ReplicaQueue> replicaQueues = new LinkedHashMap<>();
    private final Gson gson;

    /** M4 — được gọi khi backup trả 409 NOT_PRIMARY (epoch của mình thấp hơn). */
    private volatile java.util.function.Consumer<String> fencingListener;

    public WriteCoordinator(List<String> replicaUrls) {
        this(replicaUrls, resolveDefaultQueueCapacity());
    }

    /**
     * @param replicaQueueCapacity sức chứa FIFO của <b>mỗi</b> backup (xem
     *                             {@code -Dkv.replicaQueueCapacity}).
     */
    public WriteCoordinator(List<String> replicaUrls, int replicaQueueCapacity) {
        if (replicaQueueCapacity <= 0) {
            throw new IllegalArgumentException("replicaQueueCapacity phai > 0, nhan duoc: "
                    + replicaQueueCapacity);
        }
        this.replicaUrls = new CopyOnWriteArrayList<>(replicaUrls);
        this.gson = new Gson();
        for (String url : this.replicaUrls) {
            replicaQueues.put(url, new ReplicaQueue(url, record -> sendReplication(url, record),
                    replicaQueueCapacity,
                    ReplicaQueue.DEFAULT_BASE_BACKOFF_MILLIS,
                    ReplicaQueue.DEFAULT_MAX_BACKOFF_MILLIS));
        }
        this.writeQuorum = resolveDefaultQuorum(this.replicaUrls.size());
        System.out.printf("[WRITE-COORDINATOR] Khoi tao: %d replica, W=%d, timeout=%dms,"
                        + " moi backup co 1 FIFO queue (capacity=%d) + 1 worker%n",
                this.replicaUrls.size(), this.writeQuorum, this.replicationTimeoutMillis,
                replicaQueueCapacity);
    }

    /**
     * Sức chứa queue mặc định: {@code -Dkv.replicaQueueCapacity=N} hoặc biến môi trường
     * {@code KV_REPLICA_QUEUE_CAPACITY}, nếu không có thì {@link ReplicaQueue#DEFAULT_CAPACITY}.
     */
    public static int resolveDefaultQueueCapacity() {
        int configured = ReplicaQueue.DEFAULT_CAPACITY;
        String value = System.getProperty(PROP_REPLICA_QUEUE_CAPACITY);
        if (value == null) {
            value = System.getenv(ENV_REPLICA_QUEUE_CAPACITY);
        }
        if (value != null) {
            try {
                configured = Integer.parseInt(value.trim());
            } catch (NumberFormatException ignored) {
                // giữ mặc định
            }
        }
        return configured > 0 ? configured : ReplicaQueue.DEFAULT_CAPACITY;
    }

    /** Sức chứa FIFO đang dùng cho mỗi backup. */
    public int getReplicaQueueCapacity() {
        ReplicaQueue first = replicaQueues.values().stream().findFirst().orElse(null);
        return first != null ? first.getCapacity() : resolveDefaultQueueCapacity();
    }

    /**
     * Pre-check QT-05 E1 (phương án B): <b>mọi</b> backup còn chỗ thì mới được cấp version.
     *
     * <p>Được gọi <b>trong</b> {@code writeLock} và trước {@code versionCounter.nextVersion()}, nên
     * kết quả là chính xác: {@code replicaQueues} chỉ được ghi lúc constructor, worker chỉ làm
     * queue trống đi, và mọi lần {@code enqueue} khác cũng nằm trong cùng lock.</p>
     */
    public boolean hasCapacityForWrite() {
        for (ReplicaQueue queue : replicaQueues.values()) {
            if (!queue.hasCapacity()) {
                return false;
            }
        }
        return true;
    }

    /** Snapshot của các backup đang hết chỗ, để trả trong body {@code 503 REPLICATION_QUEUE_FULL}. */
    public List<Map<String, Object>> fullReplicas() {
        List<Map<String, Object>> full = new ArrayList<>();
        for (ReplicaQueue queue : replicaQueues.values()) {
            if (!queue.hasCapacity()) {
                full.add(queue.snapshot());
            }
        }
        return full;
    }

    /**
     * Xác định W mặc định: đọc từ {@code -Dkv.writeQuorum=N} hoặc biến môi trường
     * {@code KV_WRITE_QUORUM}, nếu không có thì dùng {@link #DEFAULT_WRITE_QUORUM}.
     * Không đòi nhiều ACK hơn số backup đang được cấu hình.
     */
    private static int resolveDefaultQuorum(int replicaCount) {
        int configured = DEFAULT_WRITE_QUORUM;
        String value = System.getProperty(PROP_WRITE_QUORUM);
        if (value == null) {
            value = System.getenv(ENV_WRITE_QUORUM);
        }
        if (value != null) {
            try {
                configured = Integer.parseInt(value.trim());
            } catch (NumberFormatException ignored) {
                // giữ mặc định
            }
        }
        if (configured < 0) {
            configured = DEFAULT_WRITE_QUORUM;
        }
        return Math.min(configured, replicaCount);
    }

    public Mode getCurrentMode() {
        return currentMode;
    }

    /** M4 — đăng ký callback khi backup từ chối vì epoch cũ (null = tắt). */
    public void setFencingListener(java.util.function.Consumer<String> fencingListener) {
        this.fencingListener = fencingListener;
    }

    public void setCurrentMode(Mode mode) {
        this.currentMode = mode;
        System.out.printf("[WRITE-COORDINATOR] Da chuyen che do replication sang: %s%n", mode);
    }

    public int getWriteQuorum() {
        return writeQuorum;
    }

    public void setWriteQuorum(int writeQuorum) {
        if (writeQuorum < 0) {
            throw new IllegalArgumentException("W phai >= 0, nhan duoc: " + writeQuorum);
        }
        this.writeQuorum = writeQuorum;
    }

    public long getReplicationTimeoutMillis() {
        return replicationTimeoutMillis;
    }

    public void setReplicationTimeoutMillis(long millis) {
        if (millis <= 0) {
            throw new IllegalArgumentException("timeout phai > 0, nhan duoc: " + millis);
        }
        this.replicationTimeoutMillis = millis;
    }

    public List<String> getReplicaUrls() {
        return List.copyOf(replicaUrls);
    }

    /** Số liệu queue/ACK để trả trong {@code /api/status}. */
    public List<Map<String, Object>> getReplicaStats() {
        List<Map<String, Object>> stats = new ArrayList<>();
        for (String url : replicaUrls) {
            ReplicaQueue queue = replicaQueues.get(url);
            if (queue != null) {
                stats.add(queue.snapshot());
            }
        }
        return stats;
    }

    /**
     * Bước 1 của một write: xếp entry vào FIFO của từng backup.
     *
     * <p>Phải gọi <b>trong</b> {@code writeLock} ngay sau khi cấp version, để thứ tự
     * entry trong queue trùng với thứ tự version (BR-05 + BR-15).</p>
     */
    public PendingReplication begin(KeyValueRecord record) {
        if (!hasCapacityForWrite()) {
            // Lưới an toàn: caller đã bỏ qua pre-check. Entry đã nằm trong WAL nên không thể
            // rút lại; chỉ có thể báo động để không âm thầm tạo lỗ hổng version.
            System.err.printf("[WRITE-COORDINATOR] SEVERE: begin() duoc goi khi queue da day"
                            + " (v%d, key='%s') -> co nguy co lo hong version, kiem tra pre-check%n",
                    record.getVersion(), record.getKey());
        }
        List<CompletableFuture<Boolean>> tickets = new ArrayList<>(replicaUrls.size());
        for (String url : replicaUrls) {
            ReplicaQueue queue = replicaQueues.get(url);
            if (queue != null) {
                tickets.add(queue.enqueue(record));
            }
        }
        return new PendingReplication(currentMode == Mode.SYNC, tickets,
                replicaUrls.size(), writeQuorum);
    }

    /**
     * Bước 2: SYNC chờ đủ {@code W} ACK (hoặc timeout); ASYNC trả ngay.
     *
     * <p>Gọi <b>ngoài</b> {@code writeLock} để nhiều client cùng chờ ACK song song.</p>
     */
    public ReplicationResult await(PendingReplication pending) {
        if (!pending.isSynchronous()) {
            return new ReplicationResult(false, 0, pending.getReplicaCount(), 0);
        }

        List<CompletableFuture<Boolean>> tickets = pending.getTickets();
        boolean timedOut = false;
        if (!tickets.isEmpty()) {
            try {
                CompletableFuture.allOf(tickets.toArray(new CompletableFuture[0]))
                        .get(replicationTimeoutMillis, TimeUnit.MILLISECONDS);
            } catch (TimeoutException e) {
                timedOut = true;
            } catch (Exception e) {
                timedOut = true;
            }
        }

        // Chỉ đếm ticket đã hoàn tất và trả về true (ACK thật).
        int ackCount = 0;
        for (CompletableFuture<Boolean> ticket : tickets) {
            if (!ticket.isDone() || ticket.isCompletedExceptionally() || ticket.isCancelled()) {
                continue;
            }
            try {
                if (Boolean.TRUE.equals(ticket.get())) {
                    ackCount++;
                }
            } catch (Exception ignored) {
                // không tính ACK
            }
        }

        int required = pending.getRequiredAcks();
        int replicaCount = pending.getReplicaCount();
        if (ackCount >= required) {
            System.out.printf("[SYNC-QUORUM] %d/%d backup ACK (can W=%d) -> OK%n",
                    ackCount, replicaCount, required);
        } else {
            System.err.printf("[SYNC-QUORUM] %d/%d backup ACK (can W=%d)%s -> WRITE_QUORUM_NOT_REACHED%n",
                    ackCount, replicaCount, required, timedOut ? " [timeout]" : "");
        }

        return new ReplicationResult(true, ackCount, replicaCount, required);
    }

    /**
     * Điều phối nhân bản theo chế độ hiện tại (tiện dụng cho test/CLI).
     *
     * @return kết quả nhân bản; caller phải kiểm tra {@link ReplicationResult#isQuorumReached()}.
     */
    public ReplicationResult replicate(KeyValueRecord record) {
        return await(begin(record));
    }

    /**
     * Gửi 1 bản ghi tới 1 backup và đọc ACK.
     *
     * <p>Phân biệt 3 trường hợp (xem {@link ReplicaQueue.SendOutcome}):</p>
     * <ul>
     *   <li>200 + {@code {"status":"ACK"}} → {@code ACK}</li>
     *   <li>200 + {@code {"status":"SKIPPED_STALE"}} → {@code STALE}: backup đã có version này
     *       nên <b>không retry</b> (retry sẽ lặp vô hạn vì phản hồi này không bao giờ đổi).</li>
     *   <li>còn lại (lỗi mạng, timeout, HTTP != 200, 409) → {@code FAILED} để queue retry.</li>
     * </ul>
     */
    private ReplicaQueue.SendOutcome sendReplication(String replicaUrl, KeyValueRecord record) {
        HttpURLConnection conn = null;
        try {
            String json = gson.toJson(record);
            URL url = URI.create(replicaUrl + "/api/replicate").toURL();
            conn = (HttpURLConnection) url.openConnection();
            conn.setRequestMethod("POST");
            conn.setRequestProperty("Content-Type", "application/json; charset=UTF-8");
            conn.setConnectTimeout((int) Math.max(1, Math.min(1000, replicationTimeoutMillis)));
            conn.setReadTimeout((int) Math.max(1, replicationTimeoutMillis));
            conn.setDoOutput(true);

            try (OutputStream os = conn.getOutputStream()) {
                os.write(json.getBytes(StandardCharsets.UTF_8));
                os.flush();
            }

            int statusCode = conn.getResponseCode();

            if (statusCode == 409) {
                // M4: backup từ chối do epoch cũ -> primary này phải tự fence.
                System.err.printf("[REPLICATION] %s tra 409 NOT_PRIMARY%n", replicaUrl);
                java.util.function.Consumer<String> listener = fencingListener;
                if (listener != null) {
                    listener.accept(replicaUrl);
                }
                closeQuietly(conn.getErrorStream());
                return ReplicaQueue.SendOutcome.FAILED;
            }

            if (statusCode != 200) {
                System.err.printf("[REPLICATION] %s tra HTTP %d -> khong tinh ACK%n",
                        replicaUrl, statusCode);
                closeQuietly(conn.getErrorStream());
                return ReplicaQueue.SendOutcome.FAILED;
            }

            String body = readAll(conn.getInputStream());
            ReplicaQueue.SendOutcome outcome = classifyBody(body);
            if (outcome == ReplicaQueue.SendOutcome.FAILED) {
                System.err.printf("[REPLICATION] %s tra 200 nhung status khong hop le: %s%n",
                        replicaUrl, body == null ? "" : body.trim());
            }
            return outcome;
        } catch (Exception e) {
            // Node có thể đang offline (sập node) hoặc timeout; ReplicaQueue sẽ retry.
            return ReplicaQueue.SendOutcome.FAILED;
        } finally {
            if (conn != null) {
                conn.disconnect();
            }
        }
    }

    /**
     * Đọc {@code status} trong body: {@code ACK} → ACK, {@code SKIPPED_STALE} → STALE,
     * còn lại → FAILED.
     */
    private ReplicaQueue.SendOutcome classifyBody(String body) {
        if (body == null || body.isBlank()) {
            return ReplicaQueue.SendOutcome.FAILED;
        }
        try {
            Map<?, ?> ack = gson.fromJson(body, Map.class);
            if (ack == null) {
                return ReplicaQueue.SendOutcome.FAILED;
            }
            Object status = ack.get("status");
            if (status == null) {
                return ReplicaQueue.SendOutcome.FAILED;
            }
            String value = String.valueOf(status);
            if ("ACK".equalsIgnoreCase(value)) {
                return ReplicaQueue.SendOutcome.ACK;
            }
            if ("SKIPPED_STALE".equalsIgnoreCase(value)) {
                return ReplicaQueue.SendOutcome.STALE;
            }
            return ReplicaQueue.SendOutcome.FAILED;
        } catch (Exception e) {
            return ReplicaQueue.SendOutcome.FAILED;
        }
    }

    private static String readAll(InputStream input) throws IOException {
        if (input == null) {
            return "";
        }
        try (Reader reader = new InputStreamReader(input, StandardCharsets.UTF_8)) {
            StringBuilder sb = new StringBuilder();
            char[] buffer = new char[1024];
            int read;
            while ((read = reader.read(buffer)) != -1) {
                sb.append(buffer, 0, read);
            }
            return sb.toString();
        }
    }

    private static void closeQuietly(InputStream input) {
        if (input != null) {
            try {
                input.close();
            } catch (IOException ignored) {
                // bỏ qua
            }
        }
    }

    /** Dừng worker của mọi backup (gọi khi PrimaryServer.stop()). */
    public void shutdown() {
        for (ReplicaQueue queue : replicaQueues.values()) {
            queue.close();
        }
        replicaQueues.clear();
    }
}
