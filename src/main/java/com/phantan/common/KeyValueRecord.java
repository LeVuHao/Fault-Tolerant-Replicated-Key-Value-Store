package com.phantan.common;

import java.util.Objects;

/**
 * KeyValueRecord - Đại diện cho một bản ghi Key-Value trong hệ thống phân tán.
 * Bám sát theo:
 * - Slide Lect06: Consistency and Replication
 * - Sách giáo trình Tanenbaum Chapter 7 (Sec 7.1 - 7.5)
 *
 * Mỗi bản ghi có:
 * - key: Khóa định danh
 * - value: Giá trị lưu trữ
 * - version: Số hiệu phiên bản tăng đơn điệu (Monotonic Version Counter)
 *            Được cấp phát bởi Primary Node để đảm bảo Total Ordering.
 * - timestamp: Thời điểm ghi (epoch milliseconds)
 * - isDeleted: Đánh dấu xóa (Tombstone pattern)
 * - requestId: ID yêu cầu gốc của client (dùng để dedup khi retry, kể cả sau restart).
 *              Field phụ, có thể null với bản ghi cũ/không có requestId.
 * - epoch: Nhiệm kỳ (term) của primary đã cấp bản ghi (M4 - fencing).
 *          Backup phải từ chối entry có epoch thấp hơn epoch nó đã biết.
 *          Bản ghi cũ chưa có field này thì đọc ra 0 (tương thích ngược).
 */
public class KeyValueRecord {
    private String key;
    private String value;
    private long version;
    private long timestamp;
    private boolean isDeleted;
    private String requestId;
    private long epoch;

    public KeyValueRecord() {
    }

    public KeyValueRecord(String key, String value, long version) {
        this(key, value, version, System.currentTimeMillis(), false);
    }

    public KeyValueRecord(String key, String value, long version, long timestamp, boolean isDeleted) {
        this(key, value, version, timestamp, isDeleted, null);
    }

    /**
     * Constructor đầy đủ, có {@code requestId} để dedup bền vững qua WAL.
     */
    public KeyValueRecord(String key, String value, long version, long timestamp,
                          boolean isDeleted, String requestId) {
        this(key, value, version, timestamp, isDeleted, requestId, 0L);
    }

    /**
     * Constructor đầy đủ, có cả {@code epoch} (M4 - fencing).
     */
    public KeyValueRecord(String key, String value, long version, long timestamp,
                          boolean isDeleted, String requestId, long epoch) {
        this.key = key;
        this.value = value;
        this.version = version;
        this.timestamp = timestamp;
        this.isDeleted = isDeleted;
        this.requestId = requestId;
        this.epoch = epoch;
    }

    public String getKey() {
        return key;
    }

    public void setKey(String key) {
        this.key = key;
    }

    public String getValue() {
        return value;
    }

    public void setValue(String value) {
        this.value = value;
    }

    public long getVersion() {
        return version;
    }

    public void setVersion(long version) {
        this.version = version;
    }

    public long getTimestamp() {
        return timestamp;
    }

    public void setTimestamp(long timestamp) {
        this.timestamp = timestamp;
    }

    public boolean isDeleted() {
        return isDeleted;
    }

    public void setDeleted(boolean deleted) {
        isDeleted = deleted;
    }

    public String getRequestId() {
        return requestId;
    }

    public void setRequestId(String requestId) {
        this.requestId = requestId;
    }

    public long getEpoch() {
        return epoch;
    }

    public void setEpoch(long epoch) {
        this.epoch = epoch;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        KeyValueRecord that = (KeyValueRecord) o;
        return version == that.version &&
                timestamp == that.timestamp &&
                isDeleted == that.isDeleted &&
                epoch == that.epoch &&
                Objects.equals(key, that.key) &&
                Objects.equals(value, that.value) &&
                Objects.equals(requestId, that.requestId);
    }

    @Override
    public int hashCode() {
        return Objects.hash(key, value, version, timestamp, isDeleted, requestId, epoch);
    }

    @Override
    public String toString() {
        return String.format("KeyValueRecord{key='%s', value='%s', v=%d, deleted=%s, ts=%d, requestId='%s', epoch=%d}",
                key, value, version, isDeleted, timestamp, requestId, epoch);
    }
}
