package com.phantan.primary;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static com.phantan.primary.TestSupport.*;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * FN-06 — Restart / WAL replay (QT-07, BR-22/BR-23/BR-24).
 *
 * <p>Dùng cùng một file WAL và dừng/khởi động lại PrimaryServer thật:
 * version không reset, state được rebuild, tombstone vẫn còn, dòng WAL hỏng cuối bị bỏ qua.</p>
 */
class RestartTest {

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

    // ---------------------------------------------------------------- TC-06-01/03/04

    @Test
    void restartGiuNguyenVersionVaState() throws Exception {
        Path wal = tempDir.resolve("wal-restart.jsonl");
        int port = freePort();
        FakeReplica replica = new FakeReplica("ACK", 0);
        closeables.add(replica);

        PrimaryServer first = startPrimary(port, List.of(replica.url()), wal, 1);
        assertEquals(200, put(port, "persist1", "v1").statusCode());
        assertEquals(200, put(port, "persist2", "v2").statusCode());
        assertEquals(200, postJson(baseUrl(port) + "/api/delete",
                "{\"key\":\"persist1\"}").statusCode());
        first.stop();

        PrimaryServer second = startPrimary(port, List.of(replica.url()), wal, 1);
        closeables.add(second::stop);

        Map<?, ?> status = json(get(baseUrl(port) + "/api/status"));
        assertEquals(3, intOf(status.get("currentVersion")), "Version khong duoc reset sau restart");
        assertEquals(1, intOf(status.get("totalKeys")));

        assertEquals(404, get(baseUrl(port) + "/api/get?key=persist1").statusCode(),
                "Key da xoa van phai 404 sau restart");

        HttpResponse<String> persist2 = get(baseUrl(port) + "/api/get?key=persist2");
        assertEquals(200, persist2.statusCode());
        Map<?, ?> body = json(persist2);
        assertEquals("v2", body.get("value"));
        assertEquals(2, intOf(body.get("version")));
    }

    // ---------------------------------------------------------------- TC-06-02

    @Test
    void putSauRestartTiepTucVersionCu() throws Exception {
        Path wal = tempDir.resolve("wal-continue.jsonl");
        int port = freePort();
        FakeReplica replica = new FakeReplica("ACK", 0);
        closeables.add(replica);

        PrimaryServer first = startPrimary(port, List.of(replica.url()), wal, 1);
        assertEquals(200, put(port, "k1", "v1").statusCode());
        assertEquals(200, put(port, "k2", "v2").statusCode());
        first.stop();

        PrimaryServer second = startPrimary(port, List.of(replica.url()), wal, 1);
        closeables.add(second::stop);

        HttpResponse<String> res = put(port, "k3", "v3");
        assertEquals(200, res.statusCode());
        assertEquals(3, intOf(json(res).get("version")), "PUT sau restart phai la v3, khong quay ve v1");
    }

    // ---------------------------------------------------------------- TC-06-05

    @Test
    void dongWalBiCatCuoiBiBoQuaVaServerVanStart() throws Exception {
        Path wal = tempDir.resolve("wal-truncated.jsonl");
        int port = freePort();
        FakeReplica replica = new FakeReplica("ACK", 0);
        closeables.add(replica);

        PrimaryServer first = startPrimary(port, List.of(replica.url()), wal, 1);
        assertEquals(200, put(port, "k1", "v1").statusCode());
        assertEquals(200, put(port, "k2", "v2").statusCode());
        first.stop();

        // Gia lap crash giua luc ghi: dong JSON cuoi bi cat, khong co newline.
        Files.writeString(wal, "{\"version\":99,\"key\":\"rac\"", StandardCharsets.UTF_8,
                StandardOpenOption.APPEND);

        PrimaryServer second = startPrimary(port, List.of(replica.url()), wal, 1);
        closeables.add(second::stop);

        Map<?, ?> status = json(get(baseUrl(port) + "/api/status"));
        assertEquals(2, intOf(status.get("currentVersion")),
                "Dong WAL bi cat phai bi bo qua, version giu nguyen 2");
        assertEquals(2, intOf(status.get("totalKeys")), "Ca k1 va k2 van song sau khi bo qua dong WAL loi");

        HttpResponse<String> res = put(port, "k3", "v3");
        assertEquals(200, res.statusCode());
        assertEquals(3, intOf(json(res).get("version")), "Server van phuc vu ghi binh thuong sau khi bo qua dong loi");
    }

    private HttpResponse<String> put(int port, String key, String value) throws Exception {
        return postJson(baseUrl(port) + "/api/put",
                "{\"key\":\"" + key + "\",\"value\":\"" + value + "\"}");
    }
}
