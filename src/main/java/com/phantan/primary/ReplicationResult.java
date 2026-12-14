package com.phantan.primary;

/**
 * Kết quả của một lần nhân bản (replication).
 *
 * <p>Dùng để Primary biết có đủ {@code W} backup ACK hay không, thay vì
 * trả {@code true}/{@code false} mơ hồ như trước.</p>
 *
 * <ul>
 *   <li>{@code synchronous = true}  → SYNC: phải đủ {@code requiredAcks} mới coi là thành công.</li>
 *   <li>{@code synchronous = false} → ASYNC: không chặn client, luôn coi là thành công.</li>
 * </ul>
 */
public final class ReplicationResult {

    private final boolean synchronous;
    private final int ackCount;
    private final int replicaCount;
    private final int requiredAcks;

    public ReplicationResult(boolean synchronous, int ackCount, int replicaCount, int requiredAcks) {
        this.synchronous = synchronous;
        this.ackCount = ackCount;
        this.replicaCount = replicaCount;
        this.requiredAcks = requiredAcks;
    }

    /** Có phải chế độ SYNC không. */
    public boolean isSynchronous() {
        return synchronous;
    }

    /** Số backup thật sự trả ACK (đã fsync). */
    public int getAckCount() {
        return ackCount;
    }

    /** Tổng số backup được cấu hình. */
    public int getReplicaCount() {
        return replicaCount;
    }

    /** Số ACK tối thiểu phải có (W). */
    public int getRequiredAcks() {
        return requiredAcks;
    }

    /**
     * Đã đủ quorum chưa.
     * ASYNC luôn trả {@code true} vì client không phải chờ backup.
     */
    public boolean isQuorumReached() {
        return !synchronous || ackCount >= requiredAcks;
    }

    @Override
    public String toString() {
        return String.format("ReplicationResult{mode=%s, ack=%d/%d, required=%d, quorum=%s}",
                synchronous ? "SYNC" : "ASYNC", ackCount, replicaCount, requiredAcks,
                isQuorumReached() ? "OK" : "NOT_REACHED");
    }
}
