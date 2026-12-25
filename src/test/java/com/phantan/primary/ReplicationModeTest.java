package com.phantan.primary;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.net.http.HttpResponse;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static com.phantan.primary.TestSupport.*;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * FN-13 — Đổi mode SYNC/ASYNC ({@code POST /api/mode?mode=}).
 *
 * <p>Đổi mode khi đang chạy phải có hiệu lực ngay cho write tiếp theo.
 * Lưu ý: handler hiện coi mọi giá trị khác {@code ASYNC} là {@code SYNC};
 * hành vi này chưa được nhóm chốt nên test không kiểm giá trị rác.</p>
 */
class ReplicationModeTest {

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

    private int startWithReplica() throws Exception {
        FakeReplica replica = new FakeReplica("ACK", 0);
        closeables.add(replica);
        int port = freePort();
        PrimaryServer primary = startPrimary(port, List.of(replica.url()),
                tempDir.resolve("wal-" + UUID.randomUUID() + ".jsonl"), 1);
        closeables.add(primary::stop);
        return port;
    }

    // ---------------------------------------------------------------- TC-13-01

    @Test
    void doiSangAsyncTraVeAsync() throws Exception {
        int port = startWithReplica();

        switchMode(port, "ASYNC");

        HttpResponse<String> res = get(baseUrl(port) + "/api/mode");
        assertEquals(200, res.statusCode());
        assertEquals("ASYNC", json(res).get("mode"));
    }

    // ---------------------------------------------------------------- TC-13-02

    @Test
    void doiSangSyncTraVeSync() throws Exception {
        int port = startWithReplica();

        switchMode(port, "ASYNC");
        switchMode(port, "SYNC");

        HttpResponse<String> res = get(baseUrl(port) + "/api/mode");
        assertEquals(200, res.statusCode());
        assertEquals("SYNC", json(res).get("mode"));
    }

    // ---------------------------------------------------------------- TC-13-03

    @Test
    void modeAnhHuongWriteTiepTheo() throws Exception {
        int port = startWithReplica();

        switchMode(port, "ASYNC");
        HttpResponse<String> asyncPut = postJson(baseUrl(port) + "/api/put",
                "{\"key\":\"mode1\",\"value\":\"v1\"}");
        assertEquals(200, asyncPut.statusCode());
        assertEquals("ASYNC", json(asyncPut).get("replicationMode"));
        assertEquals("ASYNC", statusMode(port));

        switchMode(port, "SYNC");
        HttpResponse<String> syncPut = postJson(baseUrl(port) + "/api/put",
                "{\"key\":\"mode2\",\"value\":\"v2\"}");
        assertEquals(200, syncPut.statusCode());
        assertEquals("SYNC", json(syncPut).get("replicationMode"));
        assertEquals("SYNC", statusMode(port));
    }

    /** `/api/status` để mode trong khối `replication`. */
    private String statusMode(int port) throws Exception {
        Map<?, ?> status = json(get(baseUrl(port) + "/api/status"));
        return (String) ((Map<?, ?>) status.get("replication")).get("mode");
    }
}
