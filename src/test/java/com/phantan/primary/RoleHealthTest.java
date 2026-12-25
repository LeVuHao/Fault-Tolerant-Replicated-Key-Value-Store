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
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FN-16 — {@code GET /role} và {@code GET /health} (M1, PROTOCOL.md v1).
 *
 * <p>SV2/SV3 dùng {@code /role} để biết node nào là primary và epoch hiện tại.
 * {@code /health} chỉ là liveness: không phụ thuộc trạng thái replication.</p>
 */
class RoleHealthTest {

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

    // ---------------------------------------------------------------- TC-16-01

    @Test
    void roleTraPrimaryVaLastSeqBanDau() throws Exception {
        int port = startAsyncPrimary();

        HttpResponse<String> res = get(baseUrl(port) + "/role");

        assertEquals(200, res.statusCode());
        Map<?, ?> body = json(res);
        assertEquals("PRIMARY", body.get("role"));
        assertEquals("primary-1", body.get("nodeId"));
        assertEquals(port, intOf(body.get("port")));
        assertEquals(1, intOf(body.get("epoch")), "epoch mac dinh la 1 (M4)");
        assertEquals(false, body.get("fenced"), "Chua bi fence khi backup khong cao hon");
        assertEquals(0, intOf(body.get("lastSeq")));
    }

    // ---------------------------------------------------------------- TC-16-02

    @Test
    void roleLastSeqTangTheoSauMoiWrite() throws Exception {
        int port = startAsyncPrimary();
        assertEquals(200, postJson(baseUrl(port) + "/api/put",
                "{\"key\":\"k1\",\"value\":\"v1\"}").statusCode());
        assertEquals(200, postJson(baseUrl(port) + "/api/put",
                "{\"key\":\"k2\",\"value\":\"v2\"}").statusCode());
        assertEquals(200, postJson(baseUrl(port) + "/api/delete",
                "{\"key\":\"k1\"}").statusCode());

        Map<?, ?> body = json(get(baseUrl(port) + "/role"));

        assertEquals(3, intOf(body.get("lastSeq")), "lastSeq phai bang version da cap gan nhat");
    }

    // ---------------------------------------------------------------- TC-16-03

    @Test
    void healthTra200VaUp() throws Exception {
        int port = startAsyncPrimary();

        HttpResponse<String> res = get(baseUrl(port) + "/health");

        assertEquals(200, res.statusCode());
        Map<?, ?> body = json(res);
        assertEquals("UP", body.get("status"));
        assertEquals("PRIMARY", body.get("role"));
        assertEquals(0, intOf(body.get("currentVersion")));
        assertTrue(longOf(body.get("uptimeSeconds")) >= 0, "uptimeSeconds phai >= 0");
    }

    // ---------------------------------------------------------------- TC-16-04 (tuong duong TC-12-03)

    @Test
    void healthVan200KhiBackupChetVaKhongDuQuorum() throws Exception {
        // 1 backup chet + W=2: SYNC write se 503, nhung /health khong duoc phu thuoc vao do.
        int port = freePort();
        PrimaryServer primary = startPrimary(port, List.of("http://127.0.0.1:" + freePort()),
                tempDir.resolve("wal-" + UUID.randomUUID() + ".jsonl"), 2);
        closeables.add(primary::stop);

        assertEquals(503, postJson(baseUrl(port) + "/api/put",
                "{\"key\":\"k1\",\"value\":\"v1\"}").statusCode());

        HttpResponse<String> res = get(baseUrl(port) + "/health");
        assertEquals(200, res.statusCode(), "/health chi la liveness, khong phu thuoc replication");
        assertEquals("UP", json(res).get("status"));
    }

    // ================================================================ helpers

    private int startAsyncPrimary() throws Exception {
        FakeReplica replica = new FakeReplica("ACK", 0);
        closeables.add(replica);
        int port = freePort();
        PrimaryServer primary = startPrimary(port, List.of(replica.url()),
                tempDir.resolve("wal-" + UUID.randomUUID() + ".jsonl"), 1);
        closeables.add(primary::stop);
        switchMode(port, "ASYNC");
        return port;
    }
}
