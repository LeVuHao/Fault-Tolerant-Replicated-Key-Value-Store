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
 * FN-03 — GET {@code /api/get} trên primary (BR-09, BR-11).
 */
class GetResponseTest {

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

    // ---------------------------------------------------------------- TC-03-01

    @Test
    void getKeyTonTaiTraValueVaVersion() throws Exception {
        int port = startAsyncPrimary();
        assertEquals(200, postJson(baseUrl(port) + "/api/put",
                "{\"key\":\"k1\",\"value\":\"v1\"}").statusCode());

        HttpResponse<String> res = get(baseUrl(port) + "/api/get?key=k1");

        assertEquals(200, res.statusCode());
        Map<?, ?> body = json(res);
        assertEquals(true, body.get("found"));
        assertEquals("k1", body.get("key"));
        assertEquals("v1", body.get("value"));
        assertEquals(1, intOf(body.get("version")));
        assertEquals(1, intOf(body.get("nodeVersion")));
    }

    // ---------------------------------------------------------------- TC-03-02

    @Test
    void getKeyKhongTonTaiTra404FoundFalse() throws Exception {
        int port = startAsyncPrimary();

        HttpResponse<String> res = get(baseUrl(port) + "/api/get?key=missing");

        assertEquals(404, res.statusCode());
        Map<?, ?> body = json(res);
        assertEquals(false, body.get("found"));
        assertEquals(0, intOf(body.get("nodeVersion")));
    }

    // ---------------------------------------------------------------- TC-03-04

    @Test
    void getTraBanMoiNhatSauKhiGhiDe() throws Exception {
        int port = startAsyncPrimary();
        assertEquals(200, postJson(baseUrl(port) + "/api/put",
                "{\"key\":\"k1\",\"value\":\"v1\"}").statusCode());
        assertEquals(200, postJson(baseUrl(port) + "/api/put",
                "{\"key\":\"k1\",\"value\":\"v2\"}").statusCode());

        Map<?, ?> body = json(get(baseUrl(port) + "/api/get?key=k1"));

        assertEquals("v2", body.get("value"));
        assertEquals(2, intOf(body.get("version")));
    }

    // ---------------------------------------------------------------- GET sau DELETE

    @Test
    void getSauDeleteTra404() throws Exception {
        int port = startAsyncPrimary();
        assertEquals(200, postJson(baseUrl(port) + "/api/put",
                "{\"key\":\"k1\",\"value\":\"v1\"}").statusCode());
        assertEquals(200, postJson(baseUrl(port) + "/api/delete",
                "{\"key\":\"k1\"}").statusCode());

        assertEquals(404, get(baseUrl(port) + "/api/get?key=k1").statusCode());
    }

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
