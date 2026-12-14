package com.phantan.primary;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static com.phantan.primary.TestSupport.*;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * FN-15 — {@code /api/status} và {@code /api/wal} phản ánh đúng state (TC-15-01..04).
 */
class StatusEndpointTest {

    @TempDir
    Path tempDir;

    private final List<AutoCloseable> closeables = new ArrayList<>();

    @AfterEach
    void tearDown() {
        System.clearProperty("kv.replicaQueueCapacity");
        for (AutoCloseable closeable : closeables) {
            try {
                closeable.close();
            } catch (Exception ignored) {
                // bỏ qua
            }
        }
        closeables.clear();
    }

    // ---------------------------------------------------------------- TC-15-01

    @Test
    void statusCoRolePortVaState() throws Exception {
        int port = freePort();
        FakeReplica replica = new FakeReplica("ACK", 0);
        closeables.add(replica);
        PrimaryServer primary = startPrimary(port, List.of(replica.url()),
                tempDir.resolve("wal-" + UUID.randomUUID() + ".jsonl"), 2);
        closeables.add(primary::stop);

        Map<?, ?> status = json(get(baseUrl(port) + "/api/status"));

        assertEquals("primary-1", status.get("nodeId"));
        assertEquals("PRIMARY", status.get("role"));
        assertEquals(port, intOf(status.get("port")));
        assertEquals("ONLINE", status.get("state"));
        assertEquals(0, intOf(status.get("currentVersion")));
        assertEquals(0, intOf(status.get("totalKeys")));

        Map<?, ?> replication = (Map<?, ?>) status.get("replication");
        assertEquals("SYNC", replication.get("mode"));
        assertEquals(2, intOf(replication.get("writeQuorum")));
        assertEquals(1, intOf(replication.get("replicaCount")));
        assertEquals(1024, intOf(replication.get("queueCapacity")));
        assertEquals(true, replication.get("writeAccepted"));
    }

    // ---------------------------------------------------------------- TC-15-02/TC-15-03

    @Test
    void statusKhopVersionVaSoKeyConSong() throws Exception {
        FakeReplica replica = new FakeReplica("ACK", 0);
        closeables.add(replica);
        int port = freePort();
        PrimaryServer primary = startPrimary(port, List.of(replica.url()),
                tempDir.resolve("wal-" + UUID.randomUUID() + ".jsonl"), 1);
        closeables.add(primary::stop);
        switchMode(port, "ASYNC");

        assertEquals(200, postJson(baseUrl(port) + "/api/put",
                "{\"key\":\"k1\",\"value\":\"v1\"}").statusCode());
        assertEquals(200, postJson(baseUrl(port) + "/api/put",
                "{\"key\":\"k2\",\"value\":\"v2\"}").statusCode());
        assertEquals(200, postJson(baseUrl(port) + "/api/delete",
                "{\"key\":\"k1\"}").statusCode());

        Map<?, ?> status = json(get(baseUrl(port) + "/api/status"));
        assertEquals(3, intOf(status.get("currentVersion")));
        assertEquals(1, intOf(status.get("totalKeys")), "Chi con k2 song; k1 la tombstone");
    }

    // ---------------------------------------------------------------- TC-15-04

    @Test
    void walDumpCoDoDaiBangSoEntry() throws Exception {
        FakeReplica replica = new FakeReplica("ACK", 0);
        closeables.add(replica);
        int port = freePort();
        PrimaryServer primary = startPrimary(port, List.of(replica.url()),
                tempDir.resolve("wal-" + UUID.randomUUID() + ".jsonl"), 1);
        closeables.add(primary::stop);
        switchMode(port, "ASYNC");

        for (int i = 1; i <= 3; i++) {
            assertEquals(200, postJson(baseUrl(port) + "/api/put",
                    "{\"key\":\"k" + i + "\",\"value\":\"v" + i + "\"}").statusCode());
        }

        Map<?, ?> wal = json(get(baseUrl(port) + "/api/wal"));
        assertEquals(3, intOf(wal.get("currentVersion")));
        assertEquals(3, intOf(wal.get("walLength")));
        assertEquals(3, ((List<?>) wal.get("walEntries")).size());
    }
}
