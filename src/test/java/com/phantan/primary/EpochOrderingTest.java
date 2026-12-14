package com.phantan.primary;

import com.phantan.common.KeyValueRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.net.http.HttpResponse;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static com.phantan.primary.TestSupport.*;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FN-12 — Thứ tự phiên bản theo cặp (epoch, seq), phần SV1.
 *
 * <p>Luật nhóm chốt (2026-12-14): {@code version} vẫn là {@code seq} đơn,
 * nhưng khi so hai bản ghi thì so {@code epoch} trước. Hai primary khác epoch
 * thì {@code seq} không so được với nhau.</p>
 */
class EpochOrderingTest {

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

    // ------------------------------------------------------- (1,1) > (0,999)

    @Test
    void epochMoiHonThangDuSeqNhoHon() {
        VersionStamp moi = new VersionStamp(1, 1);
        VersionStamp cu = new VersionStamp(0, 999);

        assertTrue(moi.compareTo(cu) > 0, "(1,1) phai moi hon (0,999)");
        assertTrue(moi.isNewerThan(cu));
        assertTrue(cu.isOlderThan(moi));
    }

    // ------------------------------------------------------- cùng epoch: so seq

    @Test
    void cungEpochThiSoSeq() {
        assertTrue(new VersionStamp(2, 1).compareTo(new VersionStamp(2, 2)) < 0);
        assertTrue(new VersionStamp(2, 7).compareTo(new VersionStamp(2, 3)) > 0);
    }

    @Test
    void cungEpochCungSeqThiBangNhau() {
        assertEquals(0, new VersionStamp(1, 5).compareTo(new VersionStamp(1, 5)));
        assertFalse(new VersionStamp(1, 5).isNewerThan(new VersionStamp(1, 5)));
        assertFalse(new VersionStamp(1, 5).isOlderThan(new VersionStamp(1, 5)));
    }

    // ------------------------------------------------------- không tràn số

    @Test
    void seqLonNhatCungKhongThangEpochCaoHon() {
        VersionStamp cu = new VersionStamp(0, Long.MAX_VALUE);
        VersionStamp moi = new VersionStamp(1, 0);

        assertTrue(moi.compareTo(cu) > 0, "Epoch cao hon thang ca seq=Long.MAX_VALUE");
        assertTrue(cu.compareTo(moi) < 0);
    }

    // ------------------------------------------------------- thứ tự toàn phần

    @Test
    void sapXepRaThuTuToanPhanKhongDao() {
        List<VersionStamp> ds = new ArrayList<>(List.of(
                new VersionStamp(2, 1),
                new VersionStamp(0, 999),
                new VersionStamp(1, 5),
                new VersionStamp(0, 1),
                new VersionStamp(2, 2)));
        ds.sort(null);

        assertEquals(List.of(
                new VersionStamp(0, 1),
                new VersionStamp(0, 999),
                new VersionStamp(1, 5),
                new VersionStamp(2, 1),
                new VersionStamp(2, 2)), ds);

        // So từng cặp kề nhau: phải tăng dần thật.
        for (int i = 1; i < ds.size(); i++) {
            assertTrue(ds.get(i - 1).compareTo(ds.get(i)) < 0);
        }
    }

    // ------------------------------------------------------- tích hợp primary

    @Test
    void primaryEpochCaoGanEpochThatVaoMoiEntry() throws Exception {
        FakeReplica replica = new FakeReplica("ACK", 0, 0L);
        closeables.add(replica);
        int port = startPrimaryWithEpoch(2L, List.of(replica.url()));

        HttpResponse<String> put = postJson(baseUrl(port) + "/api/put", "{\"key\":\"k1\",\"value\":\"v1\"}");
        assertEquals(200, put.statusCode());

        Map<?, ?> wal = json(get(baseUrl(port) + "/api/wal"));
        Map<?, ?> entry = (Map<?, ?>) ((List<?>) wal.get("walEntries")).get(0);

        assertEquals(2, intOf(entry.get("epoch")), "Entry phai mang epoch cua primary");
        assertEquals(1, intOf(entry.get("version")), "version van la seq don");
        assertEquals(2, intOf(json(get(baseUrl(port) + "/role")).get("epoch")));

        // Entry epoch 2 moi hon moi entry epoch 0, du seq cua no nho hon.
        VersionStamp entryStamp = new VersionStamp(intOf(entry.get("epoch")), intOf(entry.get("version")));
        assertTrue(entryStamp.isNewerThan(new VersionStamp(0, 999)));
    }

    // ------------------------------------------------------- gắn vào luồng ghi

    @Test
    void replaySapXepTheoEpochTruocSeq() throws Exception {
        Path wal = tempDir.resolve("wal-epoch-order-mixed.jsonl");
        WalStore store = new WalStore(wal);
        store.append(put(2, 5, "k", "moi"));
        store.append(put(1, 9, "k", "cu"));

        int port = startPlainPrimary(wal);

        HttpResponse<String> read = get(baseUrl(port) + "/api/get?key=k");
        assertEquals(200, read.statusCode());
        assertEquals("moi", json(read).get("value"),
                "Entry epoch 2 phai thang entry epoch 1, du seq nho hon");

        Map<?, ?> status = json(get(baseUrl(port) + "/api/status"));
        assertEquals("(2,5)", status.get("lastEpochSeq"));
        assertEquals(0, intOf(status.get("orderSkipped")));
    }

    @Test
    void replayBoQuaEntryTrungStamp() throws Exception {
        Path wal = tempDir.resolve("wal-epoch-order-dup.jsonl");
        WalStore store = new WalStore(wal);
        store.append(put(2, 3, "k", "v1"));
        store.append(put(2, 3, "k", "v1"));

        int port = startPlainPrimary(wal);

        Map<?, ?> status = json(get(baseUrl(port) + "/api/status"));
        assertEquals(1, intOf(status.get("orderSkipped")), "Stamp khong moi hon phai bi bo qua");
        assertEquals(2, intOf(json(get(baseUrl(port) + "/api/wal")).get("walLength")),
                "Bo qua khi ap state nhung khong xoa dong WAL");
    }

    @Test
    void primaryEpochThapHonWalThiTra409NotPrimary() throws Exception {
        Path wal = tempDir.resolve("wal-epoch-order-old.jsonl");
        WalStore store = new WalStore(wal);
        store.append(put(2, 5, "k", "moi"));

        int port = startPlainPrimary(wal);

        HttpResponse<String> res = postJson(baseUrl(port) + "/api/put",
                "{\"key\":\"k2\",\"value\":\"v2\"}");

        assertEquals(409, res.statusCode(), "Epoch 1 khong duoc ghi khi WAL da co epoch 2");
        assertEquals("NOT_PRIMARY", json(res).get("error"));
        assertEquals(true, json(get(baseUrl(port) + "/role")).get("fenced"));
    }

    // ================================================================ helpers

    private KeyValueRecord put(long epoch, long version, String key, String value) {
        return new KeyValueRecord(key, value, version, 0L, false, null, epoch);
    }

    private int startPlainPrimary(Path wal) throws Exception {
        FakeReplica replica = new FakeReplica("ACK", 0);
        closeables.add(replica);
        int port = freePort();
        PrimaryServer primary = startPrimary(port, List.of(replica.url()), wal, 1);
        closeables.add(primary::stop);
        switchMode(port, "ASYNC");
        return port;
    }

    private int startPrimaryWithEpoch(long epoch, List<String> replicas) throws Exception {
        int port = freePort();
        System.setProperty("kv.epoch", Long.toString(epoch));
        PrimaryServer primary;
        try {
            primary = startPrimary(port, replicas, tempDir.resolve("wal-epoch-order.jsonl"), 1);
        } finally {
            System.clearProperty("kv.epoch");
        }
        closeables.add(primary::stop);
        switchMode(port, "ASYNC");
        return port;
    }
}
