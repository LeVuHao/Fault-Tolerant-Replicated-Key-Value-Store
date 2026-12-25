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
 * FN-12 — Epoch + fencing, phần SV1 (BR-26, BR-27, BR-28).
 *
 * <p>Quy ước đã chốt cho phần này:</p>
 * <ul>
 *   <li>epoch đọc từ {@code -Dkv.epoch} / {@code KV_EPOCH}, mặc định {@code 1};</li>
 *   <li>mọi entry replicate mang field {@code epoch};</li>
 *   <li>primary bị fence khi biết có node epoch cao hơn (qua {@code /role} hoặc qua 409);</li>
 *   <li>primary bị fence trả {@code 409 NOT_PRIMARY} cho PUT/DELETE, đọc vẫn bình thường.</li>
 * </ul>
 */
class FencingTest {

    @TempDir
    Path tempDir;

    private final List<AutoCloseable> closeables = new ArrayList<>();

    @AfterEach
    void tearDown() {
        System.clearProperty("kv.epoch");
        for (AutoCloseable closeable : closeables) {
            try {
                closeable.close();
            } catch (Exception ignored) {
                // bỏ qua
            }
        }
        closeables.clear();
    }

    // ---------------------------------------------------------------- TC-12-01

    @Test
    void backupCoEpochCaoHonThiWriteTra409NotPrimary() throws Exception {
        // Backup dang o epoch 5, primary start voi epoch 1.
        FakeReplica replica = new FakeReplica("ACK", 0, 5L);
        closeables.add(replica);
        int port = startPrimaryWithEpoch(1L, List.of(replica.url()));

        HttpResponse<String> put = postJson(baseUrl(port) + "/api/put",
                "{\"key\":\"k1\",\"value\":\"v1\"}");
        HttpResponse<String> del = postJson(baseUrl(port) + "/api/delete",
                "{\"key\":\"k1\"}");

        assertEquals(409, put.statusCode(), "Primary bi fence phai tra 409");
        assertEquals("NOT_PRIMARY", json(put).get("error"));
        assertEquals(409, del.statusCode(), "DELETE cung phai bi chan");

        Map<?, ?> wal = json(get(baseUrl(port) + "/api/wal"));
        assertEquals(0, intOf(wal.get("walLength")), "Write bi fence khong duoc ghi WAL");
        assertEquals(0, intOf(wal.get("currentVersion")), "Write bi fence khong duoc cap version");
    }

    // ---------------------------------------------------------------- đọc vẫn được khi bị fence

    @Test
    void biFenceVanDocDuocDuLieuCu() throws Exception {
        int port = freePort();
        Path wal = tempDir.resolve("wal-fenced-read.jsonl");

        // Lan 1: chua co backup, ghi k1 binh thuong.
        System.setProperty("kv.epoch", "1");
        PrimaryServer first = startPrimary(port, List.of(), wal, 1);
        System.clearProperty("kv.epoch");
        switchMode(port, "ASYNC");
        assertEquals(200, postJson(baseUrl(port) + "/api/put",
                "{\"key\":\"k1\",\"value\":\"v1\"}").statusCode());
        first.stop();

        // Lan 2: restart, backup da co epoch 9 -> bi fence nhung van doc duoc du lieu cu.
        FakeReplica ahead = new FakeReplica("ACK", 0, 9L);
        closeables.add(ahead);
        PrimaryServer fenced = startPrimaryAt(port, 1L, List.of(ahead.url()), wal);
        assertTrue(fenced.isFenced(), "Primary phai bi fence vi backup epoch 9 > 1");

        assertEquals(409, postJson(baseUrl(port) + "/api/put",
                "{\"key\":\"k2\",\"value\":\"v2\"}").statusCode());
        HttpResponse<String> old = get(baseUrl(port) + "/api/get?key=k1");
        assertEquals(200, old.statusCode(), "Bi fence thi van doc duoc, chi cam ghi");
        assertEquals("v1", json(old).get("value"));
    }

    // ---------------------------------------------------------------- TC-12-02 (phần SV1: gửi epoch)

    @Test
    void entryGuiSangBackupCoEpochCuaPrimary() throws Exception {
        FakeReplica replica = new FakeReplica("ACK", 0, 1L);
        closeables.add(replica);
        int port = startPrimaryWithEpoch(3L, List.of(replica.url()));

        assertEquals(200, postJson(baseUrl(port) + "/api/put",
                "{\"key\":\"k1\",\"value\":\"v1\"}").statusCode());

        awaitTrue(() -> replica.lastRecordEpoch() == 3L, 5_000,
                "Backup phai nhan entry co epoch=3, thuc te: " + replica.lastRecordEpoch());
        assertEquals(false, json(get(baseUrl(port) + "/role")).get("fenced"));
    }

    // ---------------------------------------------------------------- TC-12-03

    @Test
    void healthVan200KhiBiFence() throws Exception {
        FakeReplica replica = new FakeReplica("ACK", 0, 5L);
        closeables.add(replica);
        int port = startPrimaryWithEpoch(1L, List.of(replica.url()));

        HttpResponse<String> health = get(baseUrl(port) + "/health");

        assertEquals(200, health.statusCode(), "/health la liveness, van 200 khi bi fence");
        assertEquals("UP", json(health).get("status"));
        assertEquals(true, json(get(baseUrl(port) + "/role")).get("fenced"));
        assertEquals(1, intOf(json(get(baseUrl(port) + "/role")).get("epoch")),
                "/role phai tra epoch that cua primary");
    }

    // ---------------------------------------------------------------- 409 từ backup -> tự fence

    @Test
    void backupTra409ThiPrimaryTuFence() throws Exception {
        // Backup tu choi moi entry (409) -> primary biet minh khong con quyen ghi.
        FakeReplica replica = new FakeReplica("ACK", 0, 1L, 409);
        closeables.add(replica);
        int port = startPrimaryWithEpoch(1L, List.of(replica.url()));
        switchMode(port, "SYNC");

        // Write dau tien van duoc nhan (SYNC se 503 vi khong co ACK), nhung phai self-fence.
        assertEquals(503, postJson(baseUrl(port) + "/api/put",
                "{\"key\":\"k1\",\"value\":\"v1\"}").statusCode());

        awaitTrue(() -> {
            try {
                return Boolean.TRUE.equals(json(get(baseUrl(port) + "/role")).get("fenced"));
            } catch (Exception e) {
                return false;
            }
        }, 5_000, "Backup tra 409 thi primary phai tu fence");

        assertEquals(409, postJson(baseUrl(port) + "/api/put",
                "{\"key\":\"k2\",\"value\":\"v2\"}").statusCode());
        assertEquals("NOT_PRIMARY", json(postJson(baseUrl(port) + "/api/put",
                "{\"key\":\"k3\",\"value\":\"v3\"}")).get("error"));
    }

    // ---------------------------------------------------------------- không fence khi epoch bằng/cao hơn

    @Test
    void khongBiFenceKhiEpochCuaMinhCaoHon() throws Exception {
        FakeReplica replica = new FakeReplica("ACK", 0, 2L);
        closeables.add(replica);
        int port = startPrimaryWithEpoch(7L, List.of(replica.url()));

        assertEquals(200, postJson(baseUrl(port) + "/api/put",
                "{\"key\":\"k1\",\"value\":\"v1\"}").statusCode());
        assertEquals(false, json(get(baseUrl(port) + "/role")).get("fenced"));
        assertEquals("ONLINE", json(get(baseUrl(port) + "/api/status")).get("state"));
    }

    // ---------------------------------------------------------------- epoch mặc định / validate config

    @Test
    void epochDocTuSystemProperty() {
        System.clearProperty("kv.epoch");
        assertEquals(PrimaryServer.DEFAULT_EPOCH, PrimaryServer.resolveEpoch());

        System.setProperty("kv.epoch", "4");
        assertEquals(4L, PrimaryServer.resolveEpoch());

        System.setProperty("kv.epoch", "0");
        assertEquals(PrimaryServer.DEFAULT_EPOCH, PrimaryServer.resolveEpoch());

        System.setProperty("kv.epoch", "khong-phai-so");
        assertEquals(PrimaryServer.DEFAULT_EPOCH, PrimaryServer.resolveEpoch());
    }

    // ================================================================ helpers

    private int startPrimaryWithEpoch(long epoch, List<String> replicas) throws Exception {
        int port = freePort();
        startPrimaryAt(port, epoch, replicas, tempDir.resolve("wal-" + UUID.randomUUID() + ".jsonl"));
        return port;
    }

    private PrimaryServer startPrimaryAt(int port, long epoch, List<String> replicas, Path wal)
            throws Exception {
        System.setProperty("kv.epoch", Long.toString(epoch));
        PrimaryServer primary = startPrimary(port, replicas, wal, 1);
        System.clearProperty("kv.epoch");
        closeables.add(primary::stop);
        switchMode(port, "ASYNC");
        return primary;
    }
}
