package com.phantan.primary;

import java.util.List;
import java.util.concurrent.CompletableFuture;

/**
 * [MODULE BẠN 1 PHỤ TRÁCH]
 * Kết quả "đã đưa entry vào hàng đợi của từng backup", trước khi biết ACK.
 *
 * <p>Tách làm hai bước để {@code PrimaryServer} giữ khóa {@code writeLock} càng ngắn càng tốt:</p>
 * <ol>
 *   <li>{@link WriteCoordinator#begin} — <b>trong</b> writeLock: cấp version, ghi WAL, xếp entry
 *       vào FIFO của từng backup. Đây là bước quyết định thứ tự nên phải nằm trong lock.</li>
 *   <li>{@link WriteCoordinator#await} — <b>ngoài</b> writeLock: chờ đủ {@code W} ACK hoặc timeout.</li>
 * </ol>
 *
 * <p>Nhờ vậy nhiều client SYNC có thể cùng chờ ACK song song, thay vì xếp hàng sau một
 * khóa toàn cục như trước.</p>
 */
public final class PendingReplication {

    private final boolean synchronous;
    private final List<CompletableFuture<Boolean>> tickets;
    private final int replicaCount;
    private final int requiredAcks;

    public PendingReplication(boolean synchronous, List<CompletableFuture<Boolean>> tickets,
                              int replicaCount, int requiredAcks) {
        this.synchronous = synchronous;
        this.tickets = List.copyOf(tickets);
        this.replicaCount = replicaCount;
        this.requiredAcks = requiredAcks;
    }

    public boolean isSynchronous() {
        return synchronous;
    }

    public List<CompletableFuture<Boolean>> getTickets() {
        return tickets;
    }

    public int getReplicaCount() {
        return replicaCount;
    }

    public int getRequiredAcks() {
        return requiredAcks;
    }
}
