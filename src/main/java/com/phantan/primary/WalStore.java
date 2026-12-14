package com.phantan.primary;

import com.google.gson.Gson;
import com.phantan.common.KeyValueRecord;

import java.io.BufferedReader;
import java.io.FileOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.locks.ReentrantLock;

/**
 * WAL bền vững cho Primary.
 *
 * Mỗi entry là một dòng JSON. Append xong phải fsync trước khi trả về,
 * để restart không làm mất version.
 */
public class WalStore {
    private final Path walFile;
    private final Gson gson;
    private final ReentrantLock lock = new ReentrantLock();

    public WalStore(Path walFile) throws IOException {
        this.walFile = walFile.toAbsolutePath();
        this.gson = new Gson();

        Path parent = this.walFile.getParent();
        if (parent != null) {
            Files.createDirectories(parent);
        }
        if (!Files.exists(this.walFile)) {
            Files.createFile(this.walFile);
        }
    }

    /**
     * Ghi thêm một entry và fsync ngay. Chỉ trả về khi dữ liệu đã xuống đĩa.
     */
    public void append(KeyValueRecord record) throws IOException {
        lock.lock();
        try {
            ensureParentDirectory();
            try (FileOutputStream fos = new FileOutputStream(walFile.toFile(), true)) {
                String line = gson.toJson(record) + "\n";
                fos.write(line.getBytes(StandardCharsets.UTF_8));
                fos.flush();
                fos.getFD().sync();
            }
        } finally {
            lock.unlock();
        }
    }

    /**
     * Tạo lại thư mục cha nếu nó bị xoá trong lúc server đang chạy.
     * Nếu không, mọi append/clear sẽ lỗi "No such file or directory".
     */
    private void ensureParentDirectory() throws IOException {
        Path parent = walFile.getParent();
        if (parent != null && !Files.exists(parent)) {
            Files.createDirectories(parent);
            System.err.printf("[WAL-WARN] Da tao lai thu muc WAL: %s%n", parent);
        }
    }

    /**
     * Đọc lại toàn bộ WAL, sắp xếp theo version tăng dần.
     * Dòng cuối bị cắt do crash sẽ bị bỏ qua.
     */
    public List<KeyValueRecord> replay() throws IOException {
        lock.lock();
        try {
            List<KeyValueRecord> records = new ArrayList<>();
            if (!Files.exists(walFile)) {
                return records;
            }

            try (BufferedReader reader = Files.newBufferedReader(walFile, StandardCharsets.UTF_8)) {
                String line;
                int lineNumber = 0;
                while ((line = reader.readLine()) != null) {
                    lineNumber++;
                    if (line.trim().isEmpty()) {
                        continue;
                    }
                    try {
                        KeyValueRecord record = gson.fromJson(line, KeyValueRecord.class);
                        if (record != null && record.getKey() != null) {
                            records.add(record);
                        }
                    } catch (Exception e) {
                        System.err.printf("[WAL-WARN] Bo qua dong %d bi loi: %s%n",
                                lineNumber, e.getMessage());
                        break;
                    }
                }
            }

            // FN-12: sort theo (epoch, seq), không chỉ seq — entry epoch cao phải replay sau,
            // dù seq của nó nhỏ hơn (epoch là fencing token).
            records.sort((a, b) -> new VersionStamp(a.getEpoch(), a.getVersion())
                    .compareTo(new VersionStamp(b.getEpoch(), b.getVersion())));
            return records;
        } finally {
            lock.unlock();
        }
    }

    public List<KeyValueRecord> getEntriesAfter(long version) throws IOException {
        List<KeyValueRecord> result = new ArrayList<>();
        for (KeyValueRecord record : replay()) {
            if (record.getVersion() > version) {
                result.add(record);
            }
        }
        return result;
    }

    public List<KeyValueRecord> getAll() throws IOException {
        return replay();
    }

    public long getMaxVersion() throws IOException {
        long max = 0;
        for (KeyValueRecord record : replay()) {
            max = Math.max(max, record.getVersion());
        }
        return max;
    }

    /**
     * Xoá sạch WAL. Chỉ dùng cho /api/clear khi demo.
     */
    public void clear() throws IOException {
        lock.lock();
        try {
            ensureParentDirectory();
            if (!Files.exists(walFile)) {
                Files.createFile(walFile);
            }
            try (FileOutputStream fos = new FileOutputStream(walFile.toFile(), false)) {
                fos.flush();
                fos.getFD().sync();
            }
        } finally {
            lock.unlock();
        }
    }

    public Path getWalFile() {
        return walFile;
    }
}
