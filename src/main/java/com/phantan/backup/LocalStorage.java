package com.phantan.backup;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.reflect.TypeToken;
import com.phantan.common.ConsoleColor;
import com.phantan.common.KeyValueRecord;

import java.io.*;
import java.lang.reflect.Type;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/**
 * LocalStorage - Quản lý lưu trữ bền vững (Local Persistent Key-Value Storage) cho Backup Replica.
 *
 * Các nguyên lý phân tán được cài đặt:
 * 1. Durability (Độ bền vững - Tanenbaum Chapter 8): Dữ liệu được lưu trữ xuống ổ đĩa bền vững
 *    dưới dạng Snapshot JSON và Write-Ahead Log (WAL).
 * 2. Crash Recovery (Phục hồi sau sự cố): Khi node bị tắt đột ngột (crash/kill) rồi khởi động lại,
 *    node tự nạp lại toàn bộ dữ liệu từ đĩa và khôi phục số version hiện tại.
 * 3. Atomic Write (Ghi đĩa nguyên tử): Sử dụng cơ chế ghi file tạm (.tmp) rồi Atomic Move để
 *    chống file corruption khi sập nguồn điện giữa lúc đang ghi.
 * 4. Idempotency & Monotonic Version Ordering: Đảm bảo chỉ áp dụng bản ghi mới hơn hoặc bằng,
 *    không bị ghi đè bởi bản ghi cũ lạc hậu (Stale Update Rejection).
 * 5. Log Compaction: Hỗ trợ nén WAL sau khi checkpoint snapshot được ghi bền vững.
 */
public class LocalStorage {
    private final String dataDir;
    private final Path storeFilePath;
    private final Path walFilePath;
    private final Gson gson;
    private final Gson walGson;

    // Bảng băm trên RAM (In-Memory MemTable) phục vụ truy vấn đọc O(1)
    private final Map<String, KeyValueRecord> memTable;
    // Phiên bản logic cao nhất hiện tại của Replica (Checkpoint / High Watermark)
    private final AtomicLong currentVersion;
    // Khóa đọc-ghi cho phép nhiều luồng đọc song song, độc quyền khi ghi đĩa
    private final ReentrantReadWriteLock rwLock;

    public LocalStorage(String dataDir) {
        this.dataDir = dataDir;
        this.storeFilePath = Paths.get(dataDir, "store.json");
        this.walFilePath = Paths.get(dataDir, "wal.log");
        this.gson = new GsonBuilder().setPrettyPrinting().create();
        this.walGson = new Gson(); // Compact JSON (1 dòng/bản ghi - NDJSON) để replay từng dòng WAL
        this.memTable = new ConcurrentHashMap<>();
        this.currentVersion = new AtomicLong(0);
        this.rwLock = new ReentrantReadWriteLock();

        // Khởi tạo thư mục lưu trữ nếu chưa có
        try {
            Files.createDirectories(Paths.get(dataDir));
        } catch (IOException e) {
            System.err.println(ConsoleColor.red("[PERSISTENCE-ERROR] Khong the tao thu muc du lieu: " + e.getMessage()));
        }

        // Tự động khôi phục dữ liệu từ đĩa cứng khi khởi động (Crash Recovery)
        loadFromDisk();
    }

    /**
     * Khôi phục toàn bộ trạng thái từ đĩa cứng (Snapshot + WAL)
     */
    public synchronized void loadFromDisk() {
        // Giữ writeLock để cô lập trạng thái khởi tạo trước khi phục vụ đọc/ghi từ mạng
        rwLock.writeLock().lock();
        try {
            memTable.clear();
            currentVersion.set(0);

            // Bước 1: Nạp ảnh chụp trạng thái (Snapshot) từ store.json để khôi phục nhanh MemTable
            if (Files.exists(storeFilePath)) {
                try (Reader reader = Files.newBufferedReader(storeFilePath, StandardCharsets.UTF_8)) {
                    Type type = new TypeToken<Map<String, KeyValueRecord>>() {}.getType();
                    Map<String, KeyValueRecord> loaded = gson.fromJson(reader, type);
                    if (loaded != null) {
                        for (Map.Entry<String, KeyValueRecord> entry : loaded.entrySet()) {
                            memTable.put(entry.getKey(), entry.getValue());
                            // Xác định High Watermark (version lớn nhất) làm checkpoint cho Catch-Up
                            if (entry.getValue().getVersion() > currentVersion.get()) {
                                currentVersion.set(entry.getValue().getVersion());
                            }
                        }
                    }
                    System.out.printf(ConsoleColor.green("[PERSISTENCE] [CRASH-RECOVERY] Da nap thanh cong %d keys tu %s. Version hien tai: %s%n"),
                            memTable.size(), storeFilePath.getFileName(), ConsoleColor.bold("v" + currentVersion.get()));
                } catch (Exception e) {
                    System.err.println(ConsoleColor.yellow("[PERSISTENCE-WARN] Loi khi doc file store.json: " + e.getMessage()));
                }
            } else {
                System.out.printf("[PERSISTENCE] [INIT] Chua co file snapshot cu (%s). Khoi tao kho luu tru moi tinh (v0).%n",
                        storeFilePath.getFileName());
            }

            // Bước 2: Phát lại nhật ký WAL (Log Replay) nhằm khôi phục các bản ghi đã ghi vào log nhưng chưa kịp flush ra Snapshot
            if (Files.exists(walFilePath)) {
                int walReplayed = 0;
                try (BufferedReader br = Files.newBufferedReader(walFilePath, StandardCharsets.UTF_8)) {
                    String line;
                    while ((line = br.readLine()) != null) {
                        line = line.trim();
                        if (line.isEmpty()) continue;
                        try {
                            KeyValueRecord record = walGson.fromJson(line, KeyValueRecord.class);
                            if (record != null) {
                                KeyValueRecord existing = memTable.get(record.getKey());
                                // Chỉ áp dụng nếu version mới hơn hoặc bằng bản ghi hiện có (Monotonic Ordering)
                                if (existing == null || record.getVersion() >= existing.getVersion()) {
                                    memTable.put(record.getKey(), record);
                                    if (record.getVersion() > currentVersion.get()) {
                                        currentVersion.set(record.getVersion());
                                    }
                                    walReplayed++;
                                }
                            }
                        } catch (Exception parseEx) {
                            // Bỏ qua dòng bị cắt dở nếu sự cố sập nguồn xảy ra ngay lúc đang append WAL
                        }
                    }
                }
                if (walReplayed > 0) {
                    System.out.printf(ConsoleColor.cyan("[PERSISTENCE] [WAL-REPLAY] Da replay %d dong tu %s. Version sau cung: %s%n"),
                            walReplayed, walFilePath.getFileName(), ConsoleColor.bold("v" + currentVersion.get()));
                    // Đồng bộ lại Snapshot trên đĩa sau khi hoàn tất replay WAL
                    persistSnapshotToDisk();
                }
            }
        } catch (Exception e) {
            System.err.println(ConsoleColor.red("[PERSISTENCE-ERROR] Loi trong qua trinh loadFromDisk: " + e.getMessage()));
        } finally {
            rwLock.writeLock().unlock();
        }
    }

    /**
     * Áp dụng một bản ghi mới từ luồng Replication của Primary.
     * Kiểm tra tính Idempotent và cập nhật đĩa.
     */
    public boolean applyRecord(KeyValueRecord record) {
        if (record == null) return false;

        rwLock.writeLock().lock();
        try {
            // Chặn cập nhật lạc hậu (Stale Update Rejection): từ chối nếu bản ghi đến muộn có version nhỏ hơn bản hiện có
            KeyValueRecord existing = memTable.get(record.getKey());
            if (existing != null && record.getVersion() < existing.getVersion()) {
                System.out.printf(ConsoleColor.yellow("[PERSISTENCE-STALE] Tu choi ban ghi loi thoi key='%s' (v%d < v%d hien tai)%n"),
                        record.getKey(), record.getVersion(), existing.getVersion());
                return false;
            }

            // Cập nhật trạng thái mới vào bảng băm RAM (bao gồm cả bản ghi Tombstone khi isDeleted=true)
            memTable.put(record.getKey(), record);

            // Tịnh tiến version checkpoint đơn điệu tăng dần của Replica
            if (record.getVersion() > currentVersion.get()) {
                currentVersion.set(record.getVersion());
            }

            // Nguyên tắc Write-Ahead Logging: ghi tuần tự vào wal.log trước, sau đó cập nhật Snapshot store.json
            appendRecordToWal(record);
            persistSnapshotToDisk();

            System.out.printf(ConsoleColor.green("[PERSISTENCE-OK] Da luu ben vung key='%s', value='%s', version=%s (isDeleted=%s)%n"),
                    record.getKey(), record.getValue(), ConsoleColor.bold("v" + record.getVersion()), record.isDeleted());
            return true;
        } finally {
            rwLock.writeLock().unlock();
        }
    }

    /**
     * Áp dụng một chuỗi bản ghi bù (Batch updates) nhận từ Catch-Up Recovery.
     * Toàn bộ danh sách được cập nhật và lưu đĩa an toàn.
     */
    public int applyBatch(List<KeyValueRecord> records) {
        if (records == null || records.isEmpty()) return 0;

        rwLock.writeLock().lock();
        try {
            int appliedCount = 0;
            // Sắp xếp theo version tăng dần để bảo đảm Total Ordering khi phát lại các bản ghi bị lỡ
            List<KeyValueRecord> sorted = new ArrayList<>(records);
            sorted.sort(Comparator.comparingLong(KeyValueRecord::getVersion));

            for (KeyValueRecord rec : sorted) {
                KeyValueRecord existing = memTable.get(rec.getKey());
                // Bảo đảm tính Idempotent: không ghi đè dữ liệu mới hơn bằng bản ghi cũ hơn
                if (existing == null || rec.getVersion() >= existing.getVersion()) {
                    memTable.put(rec.getKey(), rec);
                    if (rec.getVersion() > currentVersion.get()) {
                        currentVersion.set(rec.getVersion());
                    }
                    // Ghi nhật ký từng bước vào WAL trước khi chốt Snapshot cuối batch
                    appendRecordToWal(rec);
                    appliedCount++;
                }
            }

            // Ghi lại Snapshot store.json đúng 1 lần cho cả batch (giảm chi phí Disk I/O)
            persistSnapshotToDisk();

            System.out.printf(ConsoleColor.green("[PERSISTENCE-BATCH] Da apply thanh cong %d/%d ban ghi catch-up vao dia. Version hien tai: %s%n"),
                    appliedCount, records.size(), ConsoleColor.bold("v" + currentVersion.get()));
            return appliedCount;
        } finally {
            rwLock.writeLock().unlock();
        }
    }

    /**
     * Nén nhật ký WAL (WAL Compaction): Làm sạch WAL sau khi snapshot đã lưu an toàn
     */
    public synchronized void compactWal() {
        rwLock.writeLock().lock();
        try {
            persistSnapshotToDisk();
            Files.write(walFilePath, new byte[0], StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.CREATE);
            System.out.printf(ConsoleColor.cyan("[PERSISTENCE] [WAL-COMPACT] Da nen va lam sach WAL log thanh cong. Snapshot da duoc checkpoint tai %s%n"),
                    storeFilePath.getFileName());
        } catch (IOException e) {
            System.err.println(ConsoleColor.yellow("[WAL-COMPACT-WARN] Khong the truncate WAL: " + e.getMessage()));
        } finally {
            rwLock.writeLock().unlock();
        }
    }

    /**
     * Đọc một bản ghi theo key
     */
    public KeyValueRecord get(String key) {
        rwLock.readLock().lock();
        try {
            KeyValueRecord record = memTable.get(key);
            if (record != null && record.isDeleted()) {
                // Tombstone: Da bi xoa
                return null;
            }
            return record;
        } finally {
            rwLock.readLock().unlock();
        }
    }

    /**
     * Lấy version hiện tại của node
     */
    public long getCurrentVersion() {
        return currentVersion.get();
    }

    /**
     * Lấy tổng số key còn hiệu lực (không tính key bị tombstone xóa)
     */
    public int getActiveKeysCount() {
        rwLock.readLock().lock();
        try {
            int count = 0;
            for (KeyValueRecord rec : memTable.values()) {
                if (!rec.isDeleted()) count++;
            }
            return count;
        } finally {
            rwLock.readLock().unlock();
        }
    }

    /**
     * Lấy toàn bộ dữ liệu đang lưu trong node (dùng cho API và hiển thị Web Dashboard)
     */
    public Map<String, KeyValueRecord> getAllRecords() {
        rwLock.readLock().lock();
        try {
            return new HashMap<>(memTable);
        } finally {
            rwLock.readLock().unlock();
        }
    }

    /**
     * Xóa sạch dữ liệu (phục vụ reset khi bắt đầu bài test mới)
     */
    public void clearAll() {
        rwLock.writeLock().lock();
        try {
            memTable.clear();
            currentVersion.set(0);
            try {
                Files.deleteIfExists(storeFilePath);
                Files.deleteIfExists(walFilePath);
            } catch (IOException e) {
                System.err.println(ConsoleColor.yellow("[PERSISTENCE-WARN] Khong the xoa file cu: " + e.getMessage()));
            }
            System.out.println(ConsoleColor.yellow("[PERSISTENCE] Da clear toan bo du lieu va reset ve v0."));
        } finally {
            rwLock.writeLock().unlock();
        }
    }

    public String getDataDir() {
        return dataDir;
    }

    // ==========================================
    // Internal Helper Methods: Disk I/O & WAL
    // ==========================================

    private void appendRecordToWal(KeyValueRecord record) {
        // Ghi nối đuôi (Append-Only I/O) dưới dạng 1 JSON/dòng kèm flush() để bảo toàn ngay sau commit
        try (BufferedWriter bw = Files.newBufferedWriter(walFilePath, StandardCharsets.UTF_8,
                StandardOpenOption.CREATE, StandardOpenOption.APPEND)) {
            bw.write(walGson.toJson(record));
            bw.newLine();
            bw.flush();
        } catch (IOException e) {
            System.err.println(ConsoleColor.red("[WAL-ERROR] Khong the ghi vao WAL: " + e.getMessage()));
        }
    }

    /**
     * Ghi đĩa an toàn (Atomic File Replacement):
     * Ghi ra store.json.tmp trước, sau đó Atomic Move sang store.json.
     * Đảm bảo nếu bị kill bất tử giữa chừng thì file store.json vẫn toàn vẹn.
     */
    private void persistSnapshotToDisk() {
        Path tempPath = Paths.get(dataDir, "store.json.tmp");
        try {
            // Bước 1: Serialize toàn bộ MemTable ra tệp tạm .tmp (tránh làm hỏng store.json nếu sập giữa chừng)
            String json = gson.toJson(memTable);
            Files.writeString(tempPath, json, StandardCharsets.UTF_8,
                    StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING);

            // Bước 2: Tráo đổi tệp nguyên tử tầng hệ điều hành (Atomic Rename/Move) từ .tmp sang store.json
            try {
                Files.move(tempPath, storeFilePath, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            } catch (AtomicMoveNotSupportedException e) {
                // Fallback nếu hệ thống tệp tin không hỗ trợ cờ ATOMIC_MOVE
                Files.move(tempPath, storeFilePath, StandardCopyOption.REPLACE_EXISTING);
            }
        } catch (IOException e) {
            System.err.println(ConsoleColor.red("[PERSISTENCE-ERROR] Khong the luu snapshot xuong dia: " + e.getMessage()));
        }
    }
}
