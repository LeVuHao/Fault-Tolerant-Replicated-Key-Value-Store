package com.phantan.primary;

/**
 * [MODULE BẠN 1 PHỤ TRÁCH] — FN-12, phần SV1.
 *
 * <p>So sánh phiên bản theo cặp <b>(epoch, seq)</b>:</p>
 * <ul>
 *   <li>{@code epoch} là nhiệm kỳ (fencing token). Hai primary khác epoch thì
 *       {@code seq} <b>không</b> so được với nhau;</li>
 *   <li>epoch lớn hơn luôn thắng, dù {@code seq} nhỏ hơn. Ví dụ
 *       {@code (1, 1) > (0, 999)};</li>
 *   <li>epoch bằng nhau mới so {@code seq}.</li>
 * </ul>
 *
 * <p>Giống cặp {@code (term, index)} của Raft. Lớp này <b>không</b> đổi
 * format WAL, không đổi field {@code version} (vẫn là {@code seq} đơn),
 * và không phụ thuộc {@code System.currentTimeMillis()}.</p>
 *
 * <p>Chưa gắn vào {@link WriteCoordinator}: nhóm cần chốt luật so sánh này
 * trước khi backup dùng nó để từ chối entry epoch cũ (TC-12-02, phần SV2).</p>
 */
public record VersionStamp(long epoch, long seq) implements Comparable<VersionStamp> {

    /**
     * So hai phiên bản: epoch quyết định trước, cùng epoch mới so seq.
     *
     * @return số âm nếu {@code this} cũ hơn, 0 nếu bằng, số dương nếu mới hơn
     */
    @Override
    public int compareTo(VersionStamp other) {
        int byEpoch = Long.compare(this.epoch, other.epoch);
        if (byEpoch != 0) {
            return byEpoch;
        }
        return Long.compare(this.seq, other.seq);
    }

    /** @return true nếu {@code this} mới hơn {@code other}. */
    public boolean isNewerThan(VersionStamp other) {
        return compareTo(other) > 0;
    }

    /** @return true nếu {@code this} cũ hơn {@code other}. */
    public boolean isOlderThan(VersionStamp other) {
        return compareTo(other) < 0;
    }

    @Override
    public String toString() {
        return "(" + epoch + "," + seq + ")";
    }
}
