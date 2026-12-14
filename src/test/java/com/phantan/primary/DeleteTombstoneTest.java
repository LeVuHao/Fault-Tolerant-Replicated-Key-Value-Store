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
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FN-02 — DELETE bằng tombstone ({@code POST /api/delete}) — BR-06, BR-07, BR-08.
 *
 * <p>DELETE không xoá entry khỏi WAL: nó ghi thêm 1 dòng tombstone.
 * State RAM mới là chỗ bị xoá, nên GET sau đó trả 404.</p>
 */
class DeleteTombstoneTest {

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

    // ---------------------------------------------------------------- TC-02-01

    @Test
    void putRoiDeleteTangVersionVaCoCoIsDeleted() throws Exception {
        int port = startAsyncPrimary();
        assertEquals(200, put(port, "k1", "v1").statusCode());

        HttpResponse<String> res = delete(port, "k1");

        assertEquals(200, res.statusCode());
        Map<?, ?> body = json(res);
        assertEquals(true, body.get("success"));
        assertEquals("k1", body.get("key"));
        assertEquals(2, intOf(body.get("version")), "DELETE la write moi, version +1");
        assertEquals(true, body.get("isDeleted"));
        assertTrue(body.containsKey("ackedReplicas"), "DELETE cung tra so ACK (ASYNC = 0 vi khong cho)");
        assertTrue(((Number) body.get("latencyMs")).doubleValue() >= 0,
                "DELETE cung tra latencyMs (hop dong README 3.1)");
    }

    // ---------------------------------------------------------------- TC-02-02

    @Test
    void getSauDeleteTra404FoundFalse() throws Exception {
        int port = startAsyncPrimary();
        assertEquals(200, put(port, "k1", "v1").statusCode());
        assertEquals(200, delete(port, "k1").statusCode());

        HttpResponse<String> res = get(baseUrl(port) + "/api/get?key=k1");

        assertEquals(404, res.statusCode());
        assertEquals(false, json(res).get("found"));
    }

    // ---------------------------------------------------------------- TC-02-03

    @Test
    void walSauDeleteVanGiuCaDongPutVaTombstone() throws Exception {
        int port = startAsyncPrimary();
        assertEquals(200, put(port, "k1", "v1").statusCode());
        assertEquals(200, delete(port, "k1").statusCode());

        Map<?, ?> wal = json(get(baseUrl(port) + "/api/wal"));

        assertEquals(2, intOf(wal.get("walLength")), "Tombstone la dong moi, khong xoa dong PUT");
        assertEquals(2, intOf(wal.get("currentVersion")));

        List<?> entries = (List<?>) wal.get("walEntries");
        assertEquals(2, entries.size());

        Map<?, ?> putEntry = (Map<?, ?>) entries.get(0);
        assertEquals("k1", putEntry.get("key"));
        assertEquals("v1", putEntry.get("value"));
        assertEquals(1, intOf(putEntry.get("version")));
        assertEquals(false, putEntry.get("isDeleted"));

        Map<?, ?> deleteEntry = (Map<?, ?>) entries.get(1);
        assertEquals("k1", deleteEntry.get("key"));
        assertNull(deleteEntry.get("value"), "Tombstone phai co value=null");
        assertEquals(2, intOf(deleteEntry.get("version")));
        assertEquals(true, deleteEntry.get("isDeleted"));
    }

    // ---------------------------------------------------------------- TC-02-04

    @Test
    void restartSauDeleteVanGiuTombstoneVaTra404() throws Exception {
        int port = freePort();
        Path wal = tempDir.resolve("wal-delete-restart.jsonl");
        FakeReplica replica = new FakeReplica("ACK", 0);
        closeables.add(replica);

        PrimaryServer first = startPrimary(port, List.of(replica.url()), wal, 1);
        switchMode(port, "ASYNC");
        assertEquals(200, put(port, "k1", "v1").statusCode());
        assertEquals(200, put(port, "k2", "v2").statusCode());
        assertEquals(200, delete(port, "k1").statusCode());
        first.stop();

        PrimaryServer second = startPrimary(port, List.of(replica.url()), wal, 1);
        closeables.add(second::stop);
        switchMode(port, "ASYNC");

        assertEquals(404, get(baseUrl(port) + "/api/get?key=k1").statusCode(),
                "Tombstone phai duoc replay, key van 404");
        HttpResponse<String> alive = get(baseUrl(port) + "/api/get?key=k2");
        assertEquals(200, alive.statusCode(), "Key khong bi xoa phai con nguyen");
        assertEquals("v2", json(alive).get("value"));

        Map<?, ?> walDump = json(get(baseUrl(port) + "/api/wal"));
        assertEquals(3, intOf(walDump.get("walLength")), "Replay khong duoc xoa dong tombstone");
        assertEquals(3, intOf(walDump.get("currentVersion")));
    }

    // ---------------------------------------------------------------- TC-02-05

    /**
     * Nhóm chốt cách A (2026-12-14): DELETE key chưa tồn tại vẫn ghi tombstone.
     * Lý do: DELETE phải idempotent, và backup nào còn giữ key cũ vẫn nhận được lệnh xoá.
     */
    @Test
    void deleteKeyChuaTonTaiVanGhiTombstone() throws Exception {
        int port = startAsyncPrimary();

        HttpResponse<String> res = delete(port, "chua-co", "req-delete-1");

        assertEquals(200, res.statusCode(), "Cach A: van tra 200, khong tra 404");
        Map<?, ?> body = json(res);
        assertEquals(true, body.get("success"));
        assertEquals("chua-co", body.get("key"));
        assertEquals(true, body.get("isDeleted"));
        assertEquals(1, intOf(body.get("version")), "Van cap version moi cho tombstone");
        assertTrue(((Number) body.get("latencyMs")).doubleValue() >= 0);

        HttpResponse<String> read = get(baseUrl(port) + "/api/get?key=chua-co");
        assertEquals(404, read.statusCode());
        assertEquals(false, json(read).get("found"));

        Map<?, ?> wal = json(get(baseUrl(port) + "/api/wal"));
        assertEquals(1, intOf(wal.get("walLength")), "Tombstone phai nam trong WAL");
        Map<?, ?> entry = (Map<?, ?>) ((List<?>) wal.get("walEntries")).get(0);
        assertEquals("chua-co", entry.get("key"));
        assertNull(entry.get("value"));
        assertEquals(true, entry.get("isDeleted"));

        // Goi lai cung requestId -> dedup, khong cap seq moi, WAL khong them dong.
        HttpResponse<String> again = delete(port, "chua-co", "req-delete-1");
        assertEquals(200, again.statusCode());
        assertEquals(1, intOf(json(again).get("version")), "Retry phai tra lai version cu");
        assertEquals(1, intOf(json(get(baseUrl(port) + "/api/wal")).get("walLength")));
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

    private HttpResponse<String> put(int port, String key, String value) throws Exception {
        return postJson(baseUrl(port) + "/api/put",
                "{\"key\":\"" + key + "\",\"value\":\"" + value + "\"}");
    }

    private HttpResponse<String> delete(int port, String key) throws Exception {
        return postJson(baseUrl(port) + "/api/delete", "{\"key\":\"" + key + "\"}");
    }

    private HttpResponse<String> delete(int port, String key, String requestId) throws Exception {
        return postJson(baseUrl(port) + "/api/delete",
                "{\"key\":\"" + key + "\",\"requestId\":\"" + requestId + "\"}");
    }
}
