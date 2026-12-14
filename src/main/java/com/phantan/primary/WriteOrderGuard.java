package com.phantan.primary;

import java.util.HashMap;
import java.util.Map;

/**
 * [MODULE BẠN 1 PHỤ TRÁCH] — FN-12, phần SV1.
 *
 * <p>Giữ luật thứ tự {@code (epoch, seq)} trong luồng ghi của primary:</p>
 * <ul>
 *   <li>một bản ghi chỉ được áp vào state nếu stamp của nó <b>mới hơn</b> stamp
 *       đã áp gần nhất, và mới hơn stamp hiện có của cùng key;</li>
 *   <li>bản ghi cũ hơn (epoch thấp hơn, hoặc cùng epoch nhưng seq nhỏ hơn) bị bỏ qua,
 *       không xoá dữ liệu mới hơn;</li>
 *   <li>{@code lastApplied} dùng để chặn write đi lùi khi primary khởi động với
 *       epoch thấp hơn epoch đã có trong WAL.</li>
 * </ul>
 *
 * <p>Lớp này không đổi format WAL, không đổi field {@code version} (vẫn là
 * {@code seq} đơn), không dùng {@code System.currentTimeMillis()}.</p>
 */
final class WriteOrderGuard {

    /** Stamp mới nhất đã áp vào state. */
    private VersionStamp lastApplied = new VersionStamp(0, 0);

    /** Stamp mới nhất đã áp cho từng key. */
    private final Map<String, VersionStamp> stampByKey = new HashMap<>();

    /** Số bản ghi bị bỏ qua vì cũ hơn stamp hiện có. */
    private long skipped;

    /**
     * Kiểm tra bản ghi có được áp vào state không.
     *
     * @return true nếu {@code stamp} mới hơn {@code lastApplied} và mới hơn stamp của {@code key}
     */
    synchronized boolean shouldApply(String key, VersionStamp stamp) {
        if (stamp == null || !stamp.isNewerThan(lastApplied)) {
            return false;
        }
        VersionStamp current = stampByKey.get(key);
        return current == null || stamp.isNewerThan(current);
    }

    /** Ghi nhận bản ghi đã được áp vào state. */
    synchronized void onApplied(String key, VersionStamp stamp) {
        if (stamp.isNewerThan(lastApplied)) {
            lastApplied = stamp;
        }
        VersionStamp current = stampByKey.get(key);
        if (current == null || stamp.isNewerThan(current)) {
            stampByKey.put(key, stamp);
        }
    }

    /** Ghi nhận một bản ghi bị bỏ qua. */
    synchronized void onSkipped() {
        skipped++;
    }

    /** @return stamp mới nhất đã áp vào state. */
    synchronized VersionStamp getLastApplied() {
        return lastApplied;
    }

    /** @return số bản ghi đã bỏ qua vì cũ hơn. */
    synchronized long getSkipped() {
        return skipped;
    }

    /** Xoá toàn bộ trạng thái (dùng cho {@code /api/clear}). */
    synchronized void reset() {
        lastApplied = new VersionStamp(0, 0);
        stampByKey.clear();
        skipped = 0;
    }
}
