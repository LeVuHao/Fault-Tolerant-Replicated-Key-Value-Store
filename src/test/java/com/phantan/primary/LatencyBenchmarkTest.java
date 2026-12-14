package com.phantan.primary;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.junit.jupiter.api.io.TempDir;

import java.net.http.HttpResponse;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;

import static com.phantan.primary.TestSupport.*;

/**
 * D1 — Đo latency ghi SYNC vs ASYNC (không chạy trong {@code mvn test}).
 *
 * <p>Cách chạy:</p>
 * <pre>
 * mvn test -Dkv.bench=true -Dtest=LatencyBenchmarkTest
 * </pre>
 *
 * <p>Kịch bản: 1 {@code PrimaryServer} + 2 {@code FakeReplica} trả ACK sau 20 ms.
 * Mỗi mode: 200 PUT tuần tự, đo từng request, in bảng {@code mode | p50 | p95 | p99 | total}.</p>
 */
@Tag("bench")
@EnabledIfSystemProperty(named = "kv.bench", matches = "true")
class LatencyBenchmarkTest {

    private static final int REQUESTS = 200;
    private static final int WARMUP = 20;
    private static final long REPLICA_DELAY_MILLIS = 20L;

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

    @Test
    void doLatencySyncVaAsync() throws Exception {
        FakeReplica backup1 = new FakeReplica("ACK", REPLICA_DELAY_MILLIS);
        FakeReplica backup2 = new FakeReplica("ACK", REPLICA_DELAY_MILLIS);

        int port = freePort();
        PrimaryServer primary = startPrimary(port, List.of(backup1.url(), backup2.url()),
                tempDir.resolve("wal-bench-" + UUID.randomUUID() + ".jsonl"), 2);
        // Dừng primary trước để queue không retry vào backup đã đóng.
        closeables.add(primary::stop);
        closeables.add(backup1);
        closeables.add(backup2);

        long[] sync = measure(port, "SYNC", "sync");
        long[] async = measure(port, "ASYNC", "async");

        System.out.println();
        System.out.println("D1 latency: " + REQUESTS + " PUT tuan tu, 2 backup ACK sau "
                + REPLICA_DELAY_MILLIS + " ms, W=2 (don vi: ms)");
        System.out.println("| mode  | p50 | p95 | p99 | total |");
        System.out.println("|-------|-----|-----|-----|-------|");
        System.out.println(row("SYNC", sync));
        System.out.println(row("ASYNC", async));
        System.out.println();
    }

    /** Chạy 1 lượt đo cho một mode, trả về latency từng request (ms). */
    private long[] measure(int port, String mode, String keyPrefix) throws Exception {
        switchMode(port, mode);
        for (int i = 0; i < WARMUP; i++) {
            put(port, keyPrefix + "-warm-" + i);
        }
        long[] latencies = new long[REQUESTS];
        for (int i = 0; i < REQUESTS; i++) {
            long start = System.nanoTime();
            put(port, keyPrefix + "-" + i);
            latencies[i] = (System.nanoTime() - start) / 1_000_000L;
        }
        return latencies;
    }

    private void put(int port, String key) throws Exception {
        HttpResponse<String> res = postJson(baseUrl(port) + "/api/put",
                "{\"key\":\"" + key + "\",\"value\":\"bench\"}");
        if (res.statusCode() != 200) {
            throw new IllegalStateException("PUT " + key + " -> " + res.statusCode() + ": " + res.body());
        }
    }

    private static String row(String mode, long[] latencies) {
        long[] sorted = latencies.clone();
        Arrays.sort(sorted);
        return String.format("| %-5s | %3d | %3d | %3d | %5d |",
                mode, percentile(sorted, 50), percentile(sorted, 95),
                percentile(sorted, 99), Arrays.stream(sorted).sum());
    }

    /** Percentile kiểu nearest-rank. */
    private static long percentile(long[] sorted, int p) {
        int rank = (int) Math.ceil(p / 100.0 * sorted.length);
        int index = Math.max(0, Math.min(sorted.length - 1, rank - 1));
        return sorted[index];
    }
}
