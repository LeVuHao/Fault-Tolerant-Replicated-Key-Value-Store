package com.phantan.primary;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.net.http.HttpResponse;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import static com.phantan.primary.TestSupport.*;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FN-08 — ASYNC replication (QT-05, BR-16).
 *
 * <p>ASYNC trả 200 ngay sau WAL fsync, không phụ thuộc tốc độ/trạng thái backup;
 * SYNC thì phải chờ ACK nên bị chặn bởi backup chậm.</p>
 */
class AsyncDoesNotBlockTest {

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

    // ---------------------------------------------------------------- TC-08-01

    @Test
    void asyncVoiBackupChetVanTra200Nhanh() throws Exception {
        int port = freePort();
        PrimaryServer primary = startPrimary(port, List.of("http://127.0.0.1:" + freePort()),
                tempDir.resolve("wal-" + UUID.randomUUID() + ".jsonl"), 1);
        closeables.add(primary::stop);
        switchMode(port, "ASYNC");

        long startNanos = System.nanoTime();
        HttpResponse<String> res = postJson(baseUrl(port) + "/api/put",
                "{\"key\":\"k1\",\"value\":\"v1\"}");
        long elapsedMillis = (System.nanoTime() - startNanos) / 1_000_000;

        assertEquals(200, res.statusCode(), "ASYNC khong duoc 503 khi backup chet");
        assertEquals("ASYNC", json(res).get("replicationMode"));
        assertTrue(elapsedMillis < 1_000, "ASYNC khong duoc cho backup, thuc te " + elapsedMillis + "ms");
    }

    // ---------------------------------------------------------------- TC-08-02

    @Test
    void asyncNhanhHonSyncKhiBackupCham() throws Exception {
        FakeReplica slow = new FakeReplica("ACK", 800);
        closeables.add(slow);
        int port = freePort();
        PrimaryServer primary = startPrimary(port, List.of(slow.url()),
                tempDir.resolve("wal-" + UUID.randomUUID() + ".jsonl"), 1);
        closeables.add(primary::stop);

        switchMode(port, "ASYNC");
        long asyncStart = System.nanoTime();
        assertEquals(200, postJson(baseUrl(port) + "/api/put",
                "{\"key\":\"k1\",\"value\":\"v1\"}").statusCode());
        long asyncMillis = (System.nanoTime() - asyncStart) / 1_000_000;

        switchMode(port, "SYNC");
        long syncStart = System.nanoTime();
        assertEquals(200, postJson(baseUrl(port) + "/api/put",
                "{\"key\":\"k2\",\"value\":\"v2\"}").statusCode());
        long syncMillis = (System.nanoTime() - syncStart) / 1_000_000;

        assertTrue(asyncMillis < 500, "ASYNC phai tra nhanh, thuc te " + asyncMillis + "ms");
        assertTrue(syncMillis >= 700, "SYNC phai cho ACK cua backup cham, thuc te " + syncMillis + "ms");
    }

    // ---------------------------------------------------------------- TC-08-03

    @Test
    void asyncKhongLamMatEntryVaGiuDungThuTu() throws Exception {
        FakeReplica replica = new FakeReplica("ACK", 80);
        closeables.add(replica);
        int port = freePort();
        PrimaryServer primary = startPrimary(port, List.of(replica.url()),
                tempDir.resolve("wal-" + UUID.randomUUID() + ".jsonl"), 1);
        closeables.add(primary::stop);
        switchMode(port, "ASYNC");

        for (int i = 1; i <= 3; i++) {
            assertEquals(200, postJson(baseUrl(port) + "/api/put",
                    "{\"key\":\"k" + i + "\",\"value\":\"v" + i + "\"}").statusCode());
        }

        awaitTrue(() -> replica.versions().equals(List.of(1L, 2L, 3L)), 10_000,
                "ASYNC van phai giao du v1..v3 dung thu tu, thuc te: " + replica.versions());
    }
}
