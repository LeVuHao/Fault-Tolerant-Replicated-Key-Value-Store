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

/**
 * FN-11 — Catch-up {@code /api/catchup} (QT-06, BR-19/BR-20).
 *
 * <p>Primary phải trả đúng các entry có version > fromVersion, sort tăng dần,
 * giữ cả tombstone, và tôn trọng targetVersion.</p>
 */
class LogCatchUpTest {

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

    // ---------------------------------------------------------------- TC-11-01

    @Test
    void fromVersion1TraVeV2DenV10TheoThuTuTang() throws Exception {
        int port = startAsyncPrimary();
        putKeys(port, 10);

        HttpResponse<String> res = catchUp(port, 1);

        assertEquals(200, res.statusCode());
        Map<?, ?> body = json(res);
        List<?> records = (List<?>) body.get("missingRecords");
        assertEquals(9, records.size(), "fromVersion=1 thi phai tra v2..v10");
        assertEquals(1, intOf(body.get("fromVersion")));
        assertEquals(10, intOf(body.get("toVersion")));
        assertEquals("backup-1", body.get("replicaId"));
        for (int i = 0; i < records.size(); i++) {
            Map<?, ?> record = (Map<?, ?>) records.get(i);
            assertEquals(i + 2, intOf(record.get("version")),
                    "Danh sach phai sort tang dan, khong gap version");
        }
    }

    // ---------------------------------------------------------------- TC-11-02

    @Test
    void fromVersionBangHienTaiThiKhongCoRecord() throws Exception {
        int port = startAsyncPrimary();
        putKeys(port, 5);

        HttpResponse<String> res = catchUp(port, 5);

        assertEquals(200, res.statusCode());
        Map<?, ?> body = json(res);
        assertEquals(0, ((List<?>) body.get("missingRecords")).size());
        assertEquals(5, intOf(body.get("toVersion")));
    }

    // ---------------------------------------------------------------- TC-11-03

    @Test
    void tombstoneVanDuocTraTrongCatchUp() throws Exception {
        int port = startAsyncPrimary();
        assertEquals(200, postJson(baseUrl(port) + "/api/put",
                "{\"key\":\"k1\",\"value\":\"v1\"}").statusCode());
        assertEquals(200, postJson(baseUrl(port) + "/api/delete",
                "{\"key\":\"k1\"}").statusCode());

        HttpResponse<String> res = catchUp(port, 0);

        assertEquals(200, res.statusCode());
        List<?> records = (List<?>) json(res).get("missingRecords");
        assertEquals(2, records.size(), "BR-20: tombstone phai duoc gui cho backup");

        Map<?, ?> put = (Map<?, ?>) records.get(0);
        assertEquals("k1", put.get("key"));
        assertEquals(false, put.get("isDeleted"));

        Map<?, ?> tombstone = (Map<?, ?>) records.get(1);
        assertEquals("k1", tombstone.get("key"));
        assertEquals(true, tombstone.get("isDeleted"));
        assertNull(tombstone.get("value"), "Tombstone phai co value=null");
        assertEquals(2, intOf(tombstone.get("version")));
    }

    // ---------------------------------------------------------------- TC-11-04

    @Test
    void targetVersionGioiHanSoRecordTraVe() throws Exception {
        int port = startAsyncPrimary();
        putKeys(port, 10);

        HttpResponse<String> res = postJson(baseUrl(port) + "/api/catchup",
                "{\"replicaId\":\"backup-1\",\"fromVersion\":0,\"targetVersion\":3}");

        assertEquals(200, res.statusCode());
        List<?> records = (List<?>) json(res).get("missingRecords");
        assertEquals(3, records.size(), "targetVersion=3 thi chi tra v1..v3");
        assertEquals(3, intOf(((Map<?, ?>) records.get(2)).get("version")));
    }

    // ================================================================ helpers

    /** Primary chạy ASYNC + W=1 với 1 backup giả ACK để PUT luôn 200 và không chờ. */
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

    private void putKeys(int port, int count) throws Exception {
        for (int i = 1; i <= count; i++) {
            HttpResponse<String> res = postJson(baseUrl(port) + "/api/put",
                    "{\"key\":\"k" + i + "\",\"value\":\"v" + i + "\"}");
            assertEquals(200, res.statusCode(), "PUT k" + i + " phai thanh cong");
        }
    }

    private HttpResponse<String> catchUp(int port, long fromVersion) throws Exception {
        return postJson(baseUrl(port) + "/api/catchup",
                "{\"replicaId\":\"backup-1\",\"fromVersion\":" + fromVersion + "}");
    }
}
