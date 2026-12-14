package com.phantan.primary;

import com.phantan.common.KeyValueRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class WalStoreTest {

    @TempDir
    Path tempDir;

    @Test
    void appendAndReplayReturnsAllEntriesInVersionOrder() throws Exception {
        Path walFile = tempDir.resolve("wal.jsonl");
        WalStore store = new WalStore(walFile);

        store.append(new KeyValueRecord("k1", "v1", 1, 1000L, false));
        store.append(new KeyValueRecord("k2", "v2", 2, 1001L, false));
        store.append(new KeyValueRecord("k3", "v3", 3, 1002L, false));

        List<KeyValueRecord> records = store.replay();

        assertEquals(3, records.size());
        assertEquals(1, records.get(0).getVersion());
        assertEquals(2, records.get(1).getVersion());
        assertEquals(3, records.get(2).getVersion());
        assertEquals("v2", records.get(1).getValue());
        assertEquals(3, store.getMaxVersion());
    }

    @Test
    void tombstoneIsKeptInWal() throws Exception {
        Path walFile = tempDir.resolve("wal.jsonl");
        WalStore store = new WalStore(walFile);

        store.append(new KeyValueRecord("k1", "v1", 1, 1000L, false));
        store.append(new KeyValueRecord("k1", null, 2, 1001L, true));

        List<KeyValueRecord> records = store.replay();

        assertEquals(2, records.size());
        assertTrue(records.get(1).isDeleted());
        assertNull(records.get(1).getValue());
        assertEquals(2, records.get(1).getVersion());
    }

    @Test
    void getEntriesAfterFiltersByVersion() throws Exception {
        Path walFile = tempDir.resolve("wal.jsonl");
        WalStore store = new WalStore(walFile);

        store.append(new KeyValueRecord("k1", "v1", 1, 1000L, false));
        store.append(new KeyValueRecord("k2", "v2", 2, 1001L, false));
        store.append(new KeyValueRecord("k3", "v3", 3, 1002L, false));

        List<KeyValueRecord> missing = store.getEntriesAfter(1);

        assertEquals(2, missing.size());
        assertEquals(2, missing.get(0).getVersion());
        assertEquals(3, missing.get(1).getVersion());
    }

    @Test
    void clearTruncatesWal() throws Exception {
        Path walFile = tempDir.resolve("wal.jsonl");
        WalStore store = new WalStore(walFile);

        store.append(new KeyValueRecord("k1", "v1", 1, 1000L, false));
        store.clear();

        assertTrue(store.replay().isEmpty());
        assertEquals(0, store.getMaxVersion());
    }

    @Test
    void newInstanceReadsExistingWal() throws Exception {
        Path walFile = tempDir.resolve("wal.jsonl");

        WalStore first = new WalStore(walFile);
        first.append(new KeyValueRecord("k1", "v1", 1, 1000L, false));

        WalStore second = new WalStore(walFile);
        List<KeyValueRecord> records = second.replay();

        assertEquals(1, records.size());
        assertEquals("k1", records.get(0).getKey());
        assertEquals(1, second.getMaxVersion());
    }

    @Test
    void appendRecreatesWalDirectoryIfDeletedWhileRunning() throws Exception {
        Path walDir = tempDir.resolve("wal-dir");
        Path walFile = walDir.resolve("wal.jsonl");
        WalStore store = new WalStore(walFile);

        store.append(new KeyValueRecord("k1", "v1", 1, 1000L, false));

        // Xoá cả thư mục trong lúc store vẫn đang chạy (giống sự cố thật).
        Files.deleteIfExists(walFile);
        Files.deleteIfExists(walDir);
        assertFalse(Files.exists(walDir));

        store.append(new KeyValueRecord("k2", "v2", 2, 1001L, false));

        assertTrue(Files.exists(walDir));
        List<KeyValueRecord> records = store.replay();
        assertEquals(1, records.size());
        assertEquals("k2", records.get(0).getKey());
    }
}
