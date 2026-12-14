package com.phantan.primary;

import com.phantan.common.KeyValueRecord;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * [MODULE BẠN 1 PHỤ TRÁCH]
 * Hàng đợi FIFO cho <b>một</b> backup, do <b>đúng một</b> worker thread rút ra gửi.
 *
 * <p>Lý do tồn tại (xem docs/sv1/business-flows.md QT-04/QT-05):</p>
 * <ul>
 *   <li><b>BR-15</b> — gửi FIFO cho từng backup: entry có version nhỏ hơn phải được gửi
 *       <i>xong</i> trước entry lớn hơn. Trước đây {@code WriteCoordinator} dùng thread pool
 *       chung nên hai entry tới cùng một backup có thể chạy song song và đảo thứ tự.</li>
 *   <li><b>BR-17</b> — ASYNC vẫn giữ đúng thứ tự gửi.</li>
 *   <li><b>BR-18</b> — queue có giới hạn, không drop âm thầm (mọi lần drop đều log + đếm).</li>
 * </ul>
 *
 * <p>Mỗi entry được trả về một {@link CompletableFuture} hoàn tất ngay sau
 * <b>lần gửi đầu tiên</b>. Nhờ vậy quyết định quorum (SYNC) không phải chờ hết chuỗi retry,
 * còn retry vẫn chạy tiếp ở nền để không mất dữ liệu khi backup chỉ chập chờn.</p>
 */
public final class ReplicaQueue implements AutoCloseable {

    /** Kết quả gửi 1 entry tới backup. */
    public enum SendOutcome {
        /** Backup đã ghi + fsync và trả {@code {"status":"ACK"}}. */
        ACK,
        /**
         * Backup trả {@code SKIPPED_STALE}: nó đã có version này (hoặc cao hơn) nên gửi lại là
         * vô ích. <b>Không retry</b> (sẽ lặp vô hạn) và <b>không tính ACK</b> (BR-12).
         */
        STALE,
        /** Lỗi mạng / timeout / HTTP lỗi → retry. */
        FAILED
    }

    /** Cách gửi 1 entry tới backup. */
    @FunctionalInterface
    public interface Sender {
        SendOutcome send(KeyValueRecord record);
    }

    /** Sức chứa mặc định của hàng đợi. */
    public static final int DEFAULT_CAPACITY = 1024;

    /** Backoff khởi điểm; mỗi lần retry gấp đôi, chặn trên bởi {@link #DEFAULT_MAX_BACKOFF_MILLIS}. */
    public static final long DEFAULT_BASE_BACKOFF_MILLIS = 100L;

    /** Trần backoff. */
    public static final long DEFAULT_MAX_BACKOFF_MILLIS = 2_000L;

    private static final long POLL_TIMEOUT_MILLIS = 200L;

    /**
     * Chỉ in log cho vài lần retry đầu, sau đó thưa dần (mỗi 15 lần ≈ 30 s với backoff trần 2 s)
     * để cửa sổ Primary không bị ngập khi backup chết lâu.
     */
    private static final int LOG_FIRST_ATTEMPTS = 4;

    private static final int LOG_EVERY_N_ATTEMPTS = 15;

    private static final class Envelope {
        private final KeyValueRecord record;
        private final CompletableFuture<Boolean> firstAttempt = new CompletableFuture<>();

        private Envelope(KeyValueRecord record) {
            this.record = record;
        }
    }

    private final String replicaUrl;
    private final Sender sender;
    private final BlockingQueue<Envelope> queue;
    private final int capacity;
    private final long baseBackoffMillis;
    private final long maxBackoffMillis;
    private final Thread worker;

    private final AtomicLong ackedCount = new AtomicLong();
    private final AtomicLong staleCount = new AtomicLong();
    private final AtomicLong retryCount = new AtomicLong();
    private final AtomicLong droppedCount = new AtomicLong();
    private final AtomicLong rejectedCount = new AtomicLong();

    private volatile long lastAckedVersion = 0L;
    private volatile boolean running = true;

    /** Entry đang bị kẹt (chưa ACK) — dùng cho /api/status và để throttle log. */
    private volatile long stuckVersion = 0L;
    private volatile int stuckAttempts = 0;
    private volatile long stuckSinceMillis = 0L;

    public ReplicaQueue(String replicaUrl, Sender sender) {
        this(replicaUrl, sender, DEFAULT_CAPACITY,
                DEFAULT_BASE_BACKOFF_MILLIS, DEFAULT_MAX_BACKOFF_MILLIS);
    }

    public ReplicaQueue(String replicaUrl, Sender sender, int capacity,
                        long baseBackoffMillis, long maxBackoffMillis) {
        if (capacity <= 0) {
            throw new IllegalArgumentException("capacity phai > 0, nhan duoc: " + capacity);
        }
        this.replicaUrl = replicaUrl;
        this.sender = sender;
        this.capacity = capacity;
        this.queue = new ArrayBlockingQueue<>(capacity);
        this.baseBackoffMillis = Math.max(1L, baseBackoffMillis);
        this.maxBackoffMillis = Math.max(this.baseBackoffMillis, maxBackoffMillis);

        this.worker = new Thread(this::runLoop, "replica-worker-" + workerName(replicaUrl));
        this.worker.setDaemon(true);
        this.worker.start();
    }

    /**
     * Đưa một entry vào cuối hàng đợi của backup này.
     *
     * <p>Không bao giờ block. Nếu queue đầy thì từ chối và trả future {@code false}.</p>
     *
     * <p><b>Chính sách đã chốt (QT-05 E1, 2026-11-28):</b> Primary kiểm tra
     * {@link #hasCapacity()} <b>trước</b> khi cấp version ({@code WriteCoordinator.hasCapacityForWrite()})
     * và trả ngay {@code 503 REPLICATION_QUEUE_FULL}. Nhánh từ chối ở đây chỉ còn là lưới an toàn
     * cho trường hợp {@code begin()} bị gọi ngoài pre-check — nếu nó xảy ra nghĩa là đã có entry
     * lọt vào WAL mà không tới backup, nên phải log to + đếm {@code rejected}.</p>
     */
    public CompletableFuture<Boolean> enqueue(KeyValueRecord record) {
        if (!running) {
            rejectedCount.incrementAndGet();
            return CompletableFuture.completedFuture(false);
        }

        Envelope envelope = new Envelope(record);
        if (!queue.offer(envelope)) {
            rejectedCount.incrementAndGet();
            System.err.printf("[REPLICA-QUEUE] %s day (capacity=%d) -> tu choi v%d cua key='%s';"
                            + " entry van trong WAL de catch-up%n",
                    replicaUrl, capacity, record.getVersion(), record.getKey());
            envelope.firstAttempt.complete(false);
            return envelope.firstAttempt;
        }
        return envelope.firstAttempt;
    }

    private void runLoop() {
        while (running) {
            Envelope envelope;
            try {
                envelope = queue.poll(POLL_TIMEOUT_MILLIS, TimeUnit.MILLISECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
            if (envelope == null) {
                continue;
            }
            deliver(envelope);
        }
    }

    /**
     * Gửi 1 entry: lần đầu quyết định kết quả trả cho client, các lần sau là retry nền.
     *
     * <p>Retry được thực hiện ngay trong worker (chứ không đẩy sang thread khác) để giữ
     * FIFO: entry phía sau chỉ được gửi khi entry phía trước đã ACK.</p>
     *
     * <p><b>Không bỏ entry sau N lần thử.</b> Nếu bỏ, backup sẽ nhận entry phía sau trong khi
     * còn thiếu entry trước — và vì backup hiện chấp nhận nhảy version, catch-up sẽ mất dấu
     * khoảng trống (đã tái hiện được: mất 13 key mà vẫn báo SYNCHRONIZED). Vì vậy worker
     * retry tới khi ACK hoặc tới khi server dừng; giới hạn bộ nhớ do {@code capacity} của queue
     * đảm nhiệm (queue đầy → từ chối, đếm {@code rejected}).</p>
     */
    private void deliver(Envelope envelope) {
        KeyValueRecord record = envelope.record;
        SendOutcome outcome = attempt(record);
        // SKIPPED_STALE không phải ACK (BR-12: ACK = đã ghi + fsync) nên quorum không tính.
        envelope.firstAttempt.complete(outcome == SendOutcome.ACK);

        if (outcome != SendOutcome.FAILED) {
            return;
        }

        markStuck(record);

        int attempt = 1;
        while (running) {
            attempt++;
            retryCount.incrementAndGet();
            stuckAttempts = attempt;
            if (shouldLog(attempt)) {
                System.err.printf("[REPLICA-QUEUE] %s chua ACK v%d (key='%s') - lan %d, cho %dms roi gui lai%n",
                        replicaUrl, record.getVersion(), record.getKey(), attempt, backoffMillis(attempt));
            }
            if (!backoff(attempt)) {
                break;
            }
            outcome = attempt(record);
            if (outcome != SendOutcome.FAILED) {
                long waitedSeconds = Math.max(0L, (System.currentTimeMillis() - stuckSinceMillis) / 1000L);
                System.err.printf("[REPLICA-QUEUE] %s da ACK v%d sau %d lan gui (treo %ds)%n",
                        replicaUrl, record.getVersion(), attempt, waitedSeconds);
                break;
            }
        }
        clearStuck();

        if (outcome == SendOutcome.FAILED) {
            // Chỉ xảy ra khi server dừng (hoặc queue bị close) giữa lúc retry.
            droppedCount.incrementAndGet();
            System.err.printf("[REPLICA-QUEUE] %s dung khi chua ACK v%d cua key='%s';"
                            + " entry van trong WAL cua Primary%n",
                    replicaUrl, record.getVersion(), record.getKey());
        }
    }

    /** Ghi nhận entry đang bị kẹt để {@code /api/status} hiển thị và để throttle log. */
    private void markStuck(KeyValueRecord record) {
        stuckVersion = record.getVersion();
        stuckAttempts = 1;
        stuckSinceMillis = System.currentTimeMillis();
        System.err.printf("[REPLICA-QUEUE] %s KHONG PHAN HOI v%d (key='%s') -> giu entry trong queue,"
                        + " retry %dms->%dms toi khi ACK; cac entry sau xep hang cho, khong nhay coc%n",
                replicaUrl, record.getVersion(), record.getKey(), baseBackoffMillis, maxBackoffMillis);
    }

    private void clearStuck() {
        stuckVersion = 0L;
        stuckAttempts = 0;
        stuckSinceMillis = 0L;
    }

    private static boolean shouldLog(int attempt) {
        return attempt <= LOG_FIRST_ATTEMPTS || attempt % LOG_EVERY_N_ATTEMPTS == 0;
    }

    private SendOutcome attempt(KeyValueRecord record) {
        SendOutcome outcome;
        try {
            outcome = sender.send(record);
        } catch (Exception e) {
            return SendOutcome.FAILED;
        }
        if (outcome == null) {
            return SendOutcome.FAILED;
        }

        if (outcome == SendOutcome.ACK) {
            ackedCount.incrementAndGet();
            lastAckedVersion = Math.max(lastAckedVersion, record.getVersion());
        } else if (outcome == SendOutcome.STALE) {
            // Backup đã vượt qua version này (thường là nhờ catch-up) nên gửi lại cũng vô ích:
            // retry sẽ lặp vô hạn và chặn cả queue. Bỏ qua nhưng phải log to + đếm.
            staleCount.incrementAndGet();
            System.err.printf("[REPLICA-QUEUE] %s tu choi v%d (key='%s') vi da co version cao hon"
                            + " (SKIPPED_STALE) -> khong retry, khong tinh ACK%n",
                    replicaUrl, record.getVersion(), record.getKey());
            System.err.printf("[REPLICA-QUEUE] CANH BAO: neu backup thuc su thieu v%d thi catch-up se"
                            + " KHONG phat hien (backup da bao version cao hon) -> kiem tra /api/data 2 ben%n",
                    record.getVersion());
        }
        return outcome;
    }

    private long backoffMillis(int attempt) {
        int shift = Math.min(attempt - 2, 20);
        return Math.min(maxBackoffMillis, baseBackoffMillis << shift);
    }

    private boolean backoff(int attempt) {
        try {
            Thread.sleep(backoffMillis(attempt));
            return running;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    public String getReplicaUrl() {
        return replicaUrl;
    }

    public int getQueueSize() {
        return queue.size();
    }

    public int getCapacity() {
        return capacity;
    }

    /**
     * Còn chỗ cho một entry mới không (worker đã rút entry ra khỏi queue thì chỗ đó được tính là trống).
     *
     * <p>Dùng cho pre-check all-or-nothing ở {@code WriteCoordinator.hasCapacityForWrite()}: phải
     * kiểm tra <b>mọi</b> backup trước khi cấp version, vì entry mà chỉ tới được một phần backup
     * sẽ tạo lỗ hổng version (xem sự cố mất 13 key 2026-11-16).</p>
     */
    public boolean hasCapacity() {
        return running && queue.size() < capacity;
    }

    /** Worker của queue còn chạy không. */
    public boolean isRunning() {
        return running;
    }

    public long getAckedCount() {
        return ackedCount.get();
    }

    public long getRetryCount() {
        return retryCount.get();
    }

    public long getDroppedCount() {
        return droppedCount.get();
    }

    public long getRejectedCount() {
        return rejectedCount.get();
    }

    public long getLastAckedVersion() {
        return lastAckedVersion;
    }

    public boolean isWorkerAlive() {
        return worker.isAlive();
    }

    /** Số liệu để trả trong {@code /api/status} (dashboard + kiểm thử). */
    public Map<String, Object> snapshot() {
        long stuck = stuckVersion;
        long stuckSeconds = stuck > 0
                ? Math.max(0L, (System.currentTimeMillis() - stuckSinceMillis) / 1000L)
                : 0L;

        Map<String, Object> data = new LinkedHashMap<>();
        data.put("replica", replicaUrl);
        // UP = đang gửi được; FULL = hết chỗ (Primary đang trả 503);
        // RETRYING = có entry chưa ACK, đang chờ backup sống lại; CLOSED = đã dừng.
        String state;
        if (!running) {
            state = "CLOSED";
        } else if (!hasCapacity()) {
            state = "FULL";
        } else if (stuck > 0) {
            state = "RETRYING";
        } else {
            state = "UP";
        }
        data.put("state", state);
        data.put("queueSize", getQueueSize());
        data.put("queueCapacity", capacity);
        data.put("acked", getAckedCount());
        data.put("stale", staleCount.get());
        data.put("retries", getRetryCount());
        data.put("dropped", getDroppedCount());
        data.put("rejected", getRejectedCount());
        data.put("lastAckedVersion", getLastAckedVersion());
        data.put("stuckVersion", stuck);
        data.put("stuckAttempts", stuck > 0 ? stuckAttempts : 0);
        data.put("stuckSeconds", stuckSeconds);
        data.put("workerAlive", isWorkerAlive());
        return data;
    }

    @Override
    public void close() {
        running = false;
        worker.interrupt();
        try {
            worker.join(500);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static String workerName(String replicaUrl) {
        if (replicaUrl == null) {
            return "unknown";
        }
        String name = replicaUrl.replace("http://", "").replace("https://", "");
        return name.replaceAll("[^A-Za-z0-9_.-]", "_");
    }
}
