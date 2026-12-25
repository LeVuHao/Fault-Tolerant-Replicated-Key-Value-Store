package com.phantan.primary;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.net.http.HttpResponse;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static com.phantan.primary.TestSupport.*;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FN-01 — PUT key-value ({@code POST /api/put}) — BR-01, BR-02, BR-04, BR-05.
 *
 * <p>Version tăng đúng +1, WAL ghi trước khi trả 200, write path tuần tự
 * (kể cả khi nhiều client gửi song song).</p>
 */
class PutFlowTest {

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

    // ---------------------------------------------------------------- TC-01-01

    @Test
    void putKeyMoiCapVersion1VaGhiWal() throws Exception {
        int port = startAsyncPrimary();

        HttpResponse<String> res = put(port, "k1", "v1");

        assertEquals(200, res.statusCode());
        Map<?, ?> body = json(res);
        assertEquals(true, body.get("success"));
        assertEquals("k1", body.get("key"));
        assertEquals("v1", body.get("value"));
        assertEquals(1, intOf(body.get("version")), "Write dau tien phai la version 1");
        assertEquals("ASYNC", body.get("replicationMode"));

        Map<?, ?> wal = json(get(baseUrl(port) + "/api/wal"));
        assertEquals(1, intOf(wal.get("walLength")), "WAL phai co dung 1 entry truoc khi bao thanh cong");
        assertEquals(1, intOf(wal.get("currentVersion")));
    }

    // ---------------------------------------------------------------- TC-01-02

    @Test
    void putCungKeyLan2CapVersionMoiVaGhiDeValue() throws Exception {
        int port = startAsyncPrimary();

        assertEquals(200, put(port, "k1", "v1").statusCode());
        HttpResponse<String> second = put(port, "k1", "v2");

        assertEquals(200, second.statusCode());
        assertEquals(2, intOf(json(second).get("version")), "Ghi de cung key van phai tang version +1");

        Map<?, ?> got = json(get(baseUrl(port) + "/api/get?key=k1"));
        assertEquals("v2", got.get("value"));
        assertEquals(2, intOf(got.get("version")));

        Map<?, ?> wal = json(get(baseUrl(port) + "/api/wal"));
        assertEquals(2, intOf(wal.get("walLength")), "Ghi de la entry moi, khong sua entry cu");
    }

    // ---------------------------------------------------------------- TC-01-03

    @Test
    void thieuKeyHoacValueThi400VaKhongTieuVersion() throws Exception {
        int port = startAsyncPrimary();

        HttpResponse<String> thieuValue = postJson(baseUrl(port) + "/api/put", "{\"key\":\"k1\"}");
        HttpResponse<String> thieuKey = postJson(baseUrl(port) + "/api/put", "{\"value\":\"v1\"}");
        HttpResponse<String> bodyRong = postJson(baseUrl(port) + "/api/put", "{}");

        assertEquals(400, thieuValue.statusCode());
        assertEquals(400, thieuKey.statusCode());
        assertEquals(400, bodyRong.statusCode());

        Map<?, ?> wal = json(get(baseUrl(port) + "/api/wal"));
        assertEquals(0, intOf(wal.get("currentVersion")), "Request sai khong duoc cap version");
        assertEquals(0, intOf(wal.get("walLength")), "Request sai khong duoc ghi WAL");
    }

    // ---------------------------------------------------------------- TC-01-04

    @Test
    void keySaiThi400VaKhongCapVersion() throws Exception {
        int port = startAsyncPrimary();

        HttpResponse<String> res = put(port, "bad key", "v1");

        assertEquals(400, res.statusCode());
        assertEquals("BAD_REQUEST", json(res).get("error"));

        assertEquals(0, intOf(json(get(baseUrl(port) + "/api/wal")).get("currentVersion")),
                "Key sai khong duoc tieu version");

        // Write hop le ngay sau do phai nhan version 1 (khong bi nhay).
        assertEquals(1, intOf(json(put(port, "good-key", "v1")).get("version")));
    }

    // ---------------------------------------------------------------- TC-01-05

    @Test
    void cungRequestIdThiCungVersionVaWalChi1Dong() throws Exception {
        int port = startAsyncPrimary();
        String body = "{\"key\":\"k1\",\"value\":\"v1\",\"requestId\":\"req-1\"}";

        HttpResponse<String> first = postJson(baseUrl(port) + "/api/put", body);
        HttpResponse<String> retry = postJson(baseUrl(port) + "/api/put", body);

        assertEquals(200, first.statusCode());
        assertEquals(200, retry.statusCode());
        assertEquals(intOf(json(first).get("version")), intOf(json(retry).get("version")),
                "Cung requestId phai tra cung version");
        assertEquals(true, json(retry).get("dedup"));

        assertEquals(1, intOf(json(get(baseUrl(port) + "/api/wal")).get("walLength")),
                "Retry khong duoc ghi them entry WAL");
    }

    // ---------------------------------------------------------------- TC-01-06

    @Test
    void syncThieuAckBackupThi503NhungWalVanGiuEntry() throws Exception {
        // 1 backup chet + W=2 -> khong du ACK.
        int port = freePort();
        int deadPort = freePort();
        PrimaryServer primary = startPrimary(port, List.of("http://127.0.0.1:" + deadPort),
                tempDir.resolve("wal-" + UUID.randomUUID() + ".jsonl"), 2);
        closeables.add(primary::stop);
        primary.setReplicationTimeoutMillis(800L);
        // mặc định là SYNC, không cần đổi mode

        HttpResponse<String> res = put(port, "k1", "v1");

        assertEquals(503, res.statusCode(), "SYNC thieu W ACK phai tra 503");
        assertEquals("WRITE_QUORUM_NOT_REACHED", json(res).get("error"));

        Map<?, ?> wal = json(get(baseUrl(port) + "/api/wal"));
        assertEquals(1, intOf(wal.get("walLength")), "Entry da fsync thi phai con trong WAL");
        assertEquals(1, intOf(wal.get("currentVersion")), "Version da cap thi khong duoc thu hoi");
    }

    // ---------------------------------------------------------------- TC-01-07

    @Test
    void nhieuPutSongSongChoVersionLienTucKhongTrungKhongNhay() throws Exception {
        int port = startAsyncPrimary();
        int writes = 20;
        ExecutorService pool = Executors.newFixedThreadPool(8);
        try {
            List<Callable<Long>> tasks = new ArrayList<>();
            for (int i = 0; i < writes; i++) {
                String key = "par-" + i;
                tasks.add(() -> {
                    HttpResponse<String> res = put(port, key, "v-" + key);
                    assertEquals(200, res.statusCode());
                    return longOf(json(res).get("version"));
                });
            }

            List<Long> versions = new ArrayList<>();
            for (Future<Long> future : pool.invokeAll(tasks)) {
                versions.add(future.get());
            }

            Set<Long> unique = new HashSet<>(versions);
            assertEquals(writes, unique.size(), "Khong duoc co version trung: " + versions);

            List<Long> sorted = new ArrayList<>(versions);
            Collections.sort(sorted);
            for (int i = 0; i < writes; i++) {
                assertEquals(i + 1L, sorted.get(i), "Version phai la day lien tuc 1..N, thuc te: " + sorted);
            }

            assertEquals(writes, intOf(json(get(baseUrl(port) + "/api/wal")).get("walLength")));
        } finally {
            pool.shutdownNow();
        }
    }

    // ---------------------------------------------------------------- TC-01-08

    /**
     * Hợp đồng README §3.1: `/api/put` trả `ackedReplicas` + `latencyMs`
     * để đối chiếu SYNC vs ASYNC.
     */
    @Test
    void putTraSoAckThucTeVaLatencyMs() throws Exception {
        FakeReplica replica = new FakeReplica("ACK", 20);
        closeables.add(replica);
        int port = freePort();
        PrimaryServer primary = startPrimary(port, List.of(replica.url()),
                tempDir.resolve("wal-latency.jsonl"), 1);
        closeables.add(primary::stop);

        switchMode(port, "SYNC");
        Map<?, ?> sync = json(put(port, "k1", "v1"));
        assertEquals(1, intOf(sync.get("ackedReplicas")), "Phai dem ACK that cua backup");
        double syncLatency = ((Number) sync.get("latencyMs")).doubleValue();
        assertTrue(syncLatency >= 20, "SYNC phai cho backup cham 20ms, do duoc " + syncLatency);

        switchMode(port, "ASYNC");
        Map<?, ?> async = json(put(port, "k2", "v2"));
        double asyncLatency = ((Number) async.get("latencyMs")).doubleValue();
        assertTrue(asyncLatency < syncLatency,
                "ASYNC phai nhanh hon SYNC: " + asyncLatency + " vs " + syncLatency);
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
}
