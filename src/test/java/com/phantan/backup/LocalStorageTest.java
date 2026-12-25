package com.phantan.backup;

import com.phantan.common.KeyValueRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Unit Test độc lập cho LocalStorage (Module của Bạn 2 - Hảo).
 * Kiểm tra các tính chất cốt lõi theo giáo trình Tanenbaum Chapter 7 & 8:
 * - Durability & Persistence (Lưu trữ đĩa an toàn)
 * - Crash Recovery (Nạp lại dữ liệu sau khi tiến trình bị kill)
 * - Monotonic Version Ordering & Idempotency
 * - Tombstone Deletion
 * - Batch Apply khi Catch-Up
 */
public class LocalStorageTest {

    private static final String TEST_DIR = "./target/unit_test_local_storage";
    private LocalStorage storage;

    @BeforeEach
    public void setUp() {
        cleanTestDirectory();
        storage = new LocalStorage(TEST_DIR);
    }

    @AfterEach
    public void tearDown() {
        cleanTestDirectory();
    }

    private void cleanTestDirectory() {
        File dir = new File(TEST_DIR);
        if (dir.exists()) {
            try {
                Files.walk(dir.toPath())
                        .sorted(Comparator.reverseOrder())
                        .map(Path::toFile)
                        .forEach(File::delete);
            } catch (IOException ignored) {}
        }
    }

    @Test
    @DisplayName("Kiểm tra ghi mới và đọc dữ liệu cơ bản (Basic Put & Get)")
    public void testBasicPutAndGet() {
        KeyValueRecord record = new KeyValueRecord("user:101", "Hao", 1);
        boolean applied = storage.applyRecord(record);

        assertTrue(applied, "Bản ghi hợp lệ phải được áp dụng thành công");
        assertEquals(1, storage.getCurrentVersion(), "Version của node phải là 1");
        assertEquals(1, storage.getActiveKeysCount(), "Số key phải là 1");

        KeyValueRecord retrieved = storage.get("user:101");
        assertNotNull(retrieved, "Phải tìm thấy key user:101");
        assertEquals("Hao", retrieved.getValue());
        assertEquals(1, retrieved.getVersion());
    }

    @Test
    @DisplayName("Kiểm tra tính thứ tự đơn điệu và từ chối bản ghi cũ lạc hậu (Stale Update Rejection)")
    public void testRejectStaleUpdate() {
        // Ghi bản ghi version 2
        storage.applyRecord(new KeyValueRecord("product:A", "Phone V2", 2));
        assertEquals("Phone V2", storage.get("product:A").getValue());
        assertEquals(2, storage.getCurrentVersion());

        // Nhận bản ghi version 1 cũ hơn đến muộn -> Phải bị từ chối
        boolean appliedStale = storage.applyRecord(new KeyValueRecord("product:A", "Phone V1", 1));
        assertFalse(appliedStale, "Bản ghi cũ v1 không được ghi đè lên v2");

        // Dữ liệu vẫn phải giữ nguyên v2
        assertEquals("Phone V2", storage.get("product:A").getValue());
        assertEquals(2, storage.getCurrentVersion());

        // Ghi bản ghi mới version 3 -> Phải thành công
        boolean appliedNewer = storage.applyRecord(new KeyValueRecord("product:A", "Phone V3", 3));
        assertTrue(appliedNewer, "Bản ghi mới v3 phải được chấp nhận");
        assertEquals("Phone V3", storage.get("product:A").getValue());
        assertEquals(3, storage.getCurrentVersion());
    }

    @Test
    @DisplayName("Kiểm tra xóa key bằng cơ chế Tombstone Pattern")
    public void testTombstoneDelete() {
        storage.applyRecord(new KeyValueRecord("session:token", "abc123xyz", 1));
        assertNotNull(storage.get("session:token"));
        assertEquals(1, storage.getActiveKeysCount());

        // Xóa key bằng Tombstone record (isDeleted = true, v2)
        KeyValueRecord deleteRecord = new KeyValueRecord("session:token", null, 2, System.currentTimeMillis(), true);
        storage.applyRecord(deleteRecord);

        // Lệnh get() phải trả về null vì key đã bị đánh dấu xóa
        assertNull(storage.get("session:token"), "Key đã xóa phải trả về null khi get()");
        assertEquals(0, storage.getActiveKeysCount(), "Số active keys phải giảm về 0");
        assertEquals(2, storage.getCurrentVersion(), "Version của node vẫn phải tăng lên 2");
    }

    @Test
    @DisplayName("Kiểm tra Crash Recovery: Tắt server đột ngột và nạp lại trạng thái từ đĩa cứng")
    public void testCrashRecoveryFromDisk() {
        // Giả lập ghi 3 keys lúc node đang hoạt động
        storage.applyRecord(new KeyValueRecord("k1", "val1", 1));
        storage.applyRecord(new KeyValueRecord("k2", "val2", 2));
        storage.applyRecord(new KeyValueRecord("k3", "val3", 3));
        assertEquals(3, storage.getCurrentVersion());

        // GIẢ LẬP SẬP TIẾN TRÌNH: Bỏ biến storage cũ đi, coi như tiến trình Java bị tắt
        storage = null;

        // TIẾN TRÌNH HỒI SINH: Khởi tạo LocalStorage mới trỏ vào cùng thư mục đĩa
        LocalStorage resurrectedStorage = new LocalStorage(TEST_DIR);

        // Kiểm tra toàn vẹn trạng thái sau phục hồi
        assertEquals(3, resurrectedStorage.getCurrentVersion(), "Version sau khi phục hồi phải đúng bằng 3");
        assertEquals(3, resurrectedStorage.getActiveKeysCount(), "Tổng số keys phải khôi phục đầy đủ");
        assertEquals("val1", resurrectedStorage.get("k1").getValue());
        assertEquals("val2", resurrectedStorage.get("k2").getValue());
        assertEquals("val3", resurrectedStorage.get("k3").getValue());
    }

    @Test
    @DisplayName("Kiểm tra áp dụng danh sách bản ghi bù (Apply Batch) trong Catch-Up Recovery")
    public void testApplyBatchCatchUp() {
        // Node ban đầu mới chỉ có v1
        storage.applyRecord(new KeyValueRecord("alpha", "A1", 1));
        assertEquals(1, storage.getCurrentVersion());

        // Nhận một batch cập nhật từ Primary: v2, v3, v4
        List<KeyValueRecord> missingUpdates = Arrays.asList(
                new KeyValueRecord("beta", "B2", 2),
                new KeyValueRecord("gamma", "C3", 3),
                new KeyValueRecord("alpha", "A4_Updated", 4)
        );

        int applied = storage.applyBatch(missingUpdates);
        assertEquals(3, applied, "Cả 3 bản ghi bù phải được áp dụng thành công");
        assertEquals(4, storage.getCurrentVersion(), "Version của node sau Catch-Up phải đạt v4");
        assertEquals(3, storage.getActiveKeysCount(), "Số keys hiệu lực phải là 3");
        assertEquals("A4_Updated", storage.get("alpha").getValue(), "Key alpha phải cập nhật lên giá trị mới nhất ở v4");
        assertEquals("B2", storage.get("beta").getValue());
        assertEquals("C3", storage.get("gamma").getValue());
    }

    @Test
    @DisplayName("Kiểm tra nén nhật ký WAL (WAL Compaction / Truncation)")
    public void testWalCompaction() throws Exception {
        storage.applyRecord(new KeyValueRecord("x", "10", 1));
        storage.applyRecord(new KeyValueRecord("y", "20", 2));

        // Nén WAL
        storage.compactWal();

        // Kiểm tra sau khi nén WAL, dữ liệu vẫn được bảo toàn trọn vẹn từ snapshot
        assertEquals(2, storage.getCurrentVersion());
        assertEquals("10", storage.get("x").getValue());
        assertEquals("20", storage.get("y").getValue());

        // Khởi động lại instance mới kiểm tra đọc snapshot
        LocalStorage reloaded = new LocalStorage(TEST_DIR);
        assertEquals(2, reloaded.getCurrentVersion());
        assertEquals("10", reloaded.get("x").getValue());
        assertEquals("20", reloaded.get("y").getValue());
    }
}

