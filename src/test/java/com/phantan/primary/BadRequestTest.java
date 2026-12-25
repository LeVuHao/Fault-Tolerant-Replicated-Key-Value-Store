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
 * FN-14 — Validate key {@code [A-Za-z0-9_.:-]{1,128}} (TC-14-01..04).
 *
 * <p>Key sai bị từ chối <b>trước</b> khi cấp version: không tiêu version, không ghi WAL.</p>
 */
class BadRequestTest {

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

    // ---------------------------------------------------------------- TC-14-01

    @Test
    void keyHopLeThi200() throws Exception {
        int port = startPrimaryWithAck();
        assertEquals(200, put(port, "user.1:a_b-c").statusCode());
    }

    // ---------------------------------------------------------------- TC-14-02

    @Test
    void keyRongThi400() throws Exception {
        int port = startPrimaryWithAck();
        assertEquals(400, put(port, "").statusCode());
    }

    // ---------------------------------------------------------------- TC-14-03

    @Test
    void keyDaiHon128Thi400() throws Exception {
        int port = startPrimaryWithAck();
        assertEquals(400, put(port, "a".repeat(129)).statusCode());
        assertEquals(200, put(port, "a".repeat(128)).statusCode());
    }

    // ---------------------------------------------------------------- TC-14-04

    @Test
    void keyCoKyTuLaThi400() throws Exception {
        int port = startPrimaryWithAck();
        assertEquals(400, put(port, "k 1").statusCode());
        assertEquals(400, put(port, "k@1").statusCode());
    }

    @Test
    void deleteVoiKeySaiThi400() throws Exception {
        int port = startPrimaryWithAck();
        HttpResponse<String> res = postJson(baseUrl(port) + "/api/delete", "{\"key\":\"bad key\"}");
        assertEquals(400, res.statusCode());
        assertEquals("BAD_REQUEST", json(res).get("error"));
    }

    @Test
    void getThieuHoacSaiKeyThi400() throws Exception {
        int port = startPrimaryWithAck();
        assertEquals(400, get(baseUrl(port) + "/api/get").statusCode());
        assertEquals(400, get(baseUrl(port) + "/api/get?key=").statusCode());
        assertEquals(400, get(baseUrl(port) + "/api/get?key=bad%20key").statusCode());
    }

    @Test
    void requestKhongHopLeKhongTieuVersionVaKhongGhiWal() throws Exception {
        int port = startPrimaryWithAck();

        assertEquals(400, put(port, "bad key").statusCode());
        assertEquals(400, put(port, "a".repeat(200)).statusCode());
        assertEquals(400, postJson(baseUrl(port) + "/api/delete", "{\"key\":\"@\"}").statusCode());

        Map<?, ?> wal = json(get(baseUrl(port) + "/api/wal"));
        assertEquals(0, intOf(wal.get("currentVersion")), "Request sai khong duoc cap version");
        assertEquals(0, intOf(wal.get("walLength")), "Request sai khong duoc ghi WAL");
    }

    // ================================================================ helpers

    private int startPrimaryWithAck() throws Exception {
        FakeReplica replica = new FakeReplica("ACK", 0);
        closeables.add(replica);
        int port = freePort();
        PrimaryServer primary = startPrimary(port, List.of(replica.url()),
                tempDir.resolve("wal-" + UUID.randomUUID() + ".jsonl"), 1);
        closeables.add(primary::stop);
        switchMode(port, "ASYNC");
        return port;
    }

    private HttpResponse<String> put(int port, String key) throws Exception {
        return postJson(baseUrl(port) + "/api/put",
                "{\"key\":\"" + key + "\",\"value\":\"v1\"}");
    }
}
