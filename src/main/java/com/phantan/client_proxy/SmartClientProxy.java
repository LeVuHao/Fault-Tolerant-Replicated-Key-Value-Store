package com.phantan.client_proxy;

import com.google.gson.Gson;
import com.phantan.common.KeyValueRecord;

import java.io.*;
import java.net.HttpURLConnection;
import java.net.URI;
import java.net.URL;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * [MODULE BẠN 3 PHỤ TRÁCH]
 * SmartClientProxy - Middleware Proxy thông minh bám sát Hình 3-10 trang 107 sách Tanenbaum.
 *
 * Tính năng:
 * 1. Duy trì Context phiên làm việc của Client:
 *    - lastWriteVersions: version lần ghi (PUT/DELETE) gần nhất do chính Client này thực hiện.
 *    - lastReadVersions : version lần đọc gần nhất của Client.
 * 2. Read-Your-Writes: Backup trả version cũ hơn lần ghi của Client -> từ chối, đọc lại từ Primary.
 * 3. Monotonic Reads : không cho phép đọc lùi về version cũ hơn lần đọc trước -> đọc lại từ Primary.
 * 4. Local Read Cache (TTL): cache chỉ được dùng khi còn hạn VÀ version >= max(lastWrite, lastRead).
 *    put() ghi đè cache, delete() vô hiệu hóa cache.
 * 5. Tự động Failover: Backup timeout / mất kết nối -> thử Backup khác -> cuối cùng là Primary.
 *
 * Quy tắc thiết kế: MỌI nhánh trả kết quả đều đi qua acceptRead() (hoặc trả null khi key không tồn tại),
 * nên lastReadVersions luôn được cập nhật, kể cả ở các nhánh fallback về Primary.
 */
public class SmartClientProxy {
    public static final long DEFAULT_CACHE_TTL_MS = 5000;
    public static final int DEFAULT_CONNECT_TIMEOUT_MS = 1500;
    public static final int DEFAULT_READ_TIMEOUT_MS = 2000;

    private static final class CacheEntry {
        final String value;
        final long version;
        final long timestamp;
        final long expiresAtMs;

        CacheEntry(String value, long version, long timestamp, long expiresAtMs) {
            this.value = value;
            this.version = version;
            this.timestamp = timestamp;
            this.expiresAtMs = expiresAtMs;
        }
    }

    private final String primaryUrl;
    private final List<String> backupUrls;
    private final Map<String, Long> lastWriteVersions;
    private final Map<String, Long> lastReadVersions;
    private final Map<String, CacheEntry> cache;
    /** Key ma Primary da xac nhan khong ton tai: doc thang Primary de Backup tre khong lam song lai gia tri cu. */
    private final Set<String> missingKeys = ConcurrentHashMap.newKeySet();
    private final Gson gson;
    private final AtomicInteger backupCursor = new AtomicInteger(0);
    private final long cacheTtlMs;
    private final int connectTimeoutMs;
    private final int readTimeoutMs;

    public SmartClientProxy(String primaryUrl, List<String> backupUrls) {
        this(primaryUrl, backupUrls, DEFAULT_CACHE_TTL_MS, DEFAULT_CONNECT_TIMEOUT_MS, DEFAULT_READ_TIMEOUT_MS);
    }

    /**
     * @param cacheTtlMs       thời gian sống của cache (ms); <= 0 nghĩa là tắt cache
     * @param connectTimeoutMs connectTimeout cho mỗi lần gọi node
     * @param readTimeoutMs    readTimeout cho mỗi lần gọi node
     */
    public SmartClientProxy(String primaryUrl, List<String> backupUrls,
                            long cacheTtlMs, int connectTimeoutMs, int readTimeoutMs) {
        this.primaryUrl = primaryUrl;
        this.backupUrls = new ArrayList<>(backupUrls);
        this.cacheTtlMs = cacheTtlMs;
        this.connectTimeoutMs = connectTimeoutMs;
        this.readTimeoutMs = readTimeoutMs;
        this.lastWriteVersions = new ConcurrentHashMap<>();
        this.lastReadVersions = new ConcurrentHashMap<>();
        this.cache = new ConcurrentHashMap<>();
        this.gson = new Gson();
    }

    // ------------------------------------------------------------------ WRITE

    /** Ghi dữ liệu: luôn gửi đến Primary, rồi cập nhật session context và cache. */
    public KeyValueRecord put(String key, String value) throws IOException {
        Map<String, String> body = new HashMap<>();
        body.put("key", key);
        body.put("value", value);
        Map<?, ?> resp = postToPrimary("/api/put", body);
        long version = ((Number) resp.get("version")).longValue();

        lastWriteVersions.merge(key, version, Math::max);
        putCache(key, value, version, System.currentTimeMillis());
        System.out.printf("[PROXY-WRITE] Client ghi '%s' thanh cong tai v%d. Session Context + Cache updated!%n", key, version);
        return new KeyValueRecord(key, value, version);
    }

    /** Xóa dữ liệu: gửi đến Primary (Tombstone), ghi nhớ version xóa và vô hiệu hóa cache. */
    public KeyValueRecord delete(String key) throws IOException {
        Map<String, String> body = new HashMap<>();
        body.put("key", key);
        Map<?, ?> resp = postToPrimary("/api/delete", body);
        long version = ((Number) resp.get("version")).longValue();

        lastWriteVersions.merge(key, version, Math::max);
        cache.remove(key);
        System.out.printf("[PROXY-DELETE] Client xoa '%s' thanh cong tai v%d. Cache da bi vo hieu hoa.%n", key, version);
        return new KeyValueRecord(key, null, version, System.currentTimeMillis(), true);
    }

    // ------------------------------------------------------------------- READ

    /**
     * Đọc dữ liệu. Thứ tự: Local Cache -> Backup (round-robin, có failover) -> Primary.
     * @return bản ghi, hoặc null nếu key không tồn tại / đã bị xóa
     */
    public KeyValueRecord get(String key) throws IOException {
        // 1. Local Read Cache: còn hạn và thỏa ngưỡng version
        KeyValueRecord cached = readFromCache(key);
        if (cached != null) {
            System.out.printf("[PROXY-CACHE-HIT] key='%s', val='%s', v=%d (khong goi mang)%n",
                    key, cached.getValue(), cached.getVersion());
            return cached;
        }

        if (missingKeys.contains(key)) {
            return readFromPrimary(key, "Key tung khong ton tai");
        }

        long lastWriteV = lastWriteVersions.getOrDefault(key, 0L);
        long lastReadV = lastReadVersions.getOrDefault(key, 0L);
        String fallbackReason = null;

        // 2. Lần lượt thử các Backup; lỗi/timeout -> sang node kế tiếp
        for (int attempts = 0; attempts < backupUrls.size() && fallbackReason == null; attempts++) {
            String backupUrl = getNextBackupUrl();
            try {
                KeyValueRecord record = fetchFromNode(backupUrl, key);

                if (record == null) {
                    // 404 có thể là "chưa replicate tới" hoặc "đã xóa" -> hỏi Primary để chắc chắn
                    System.out.printf("[PROXY-NOTFOUND] %s khong co key '%s' -> xac nhan lai voi Primary%n", backupUrl, key);
                    fallbackReason = "Backup tra 404";
                } else if (!ConsistencyValidator.checkReadYourWrites(key, record.getVersion(), lastWriteV)) {
                    System.out.printf("[PROXY-VIOLATION] READ-YOUR-WRITES VIOLATED tai %s! (Expected >= v%d, got v%d)%n",
                            backupUrl, lastWriteV, record.getVersion());
                    fallbackReason = "Read-Your-Writes violation";
                } else if (!ConsistencyValidator.checkMonotonicReads(key, record.getVersion(), lastReadV)) {
                    System.out.printf("[PROXY-VIOLATION] MONOTONIC-READS VIOLATED tai %s! (Expected >= v%d, got v%d)%n",
                            backupUrl, lastReadV, record.getVersion());
                    fallbackReason = "Monotonic Reads violation";
                } else {
                    System.out.printf("[PROXY-READ-OK] Doc tu %s thanh cong: key='%s', val='%s', v=%d%n",
                            backupUrl, key, record.getValue(), record.getVersion());
                    return acceptRead(key, record);
                }
            } catch (IOException e) { // gồm SocketTimeoutException, ConnectException
                System.out.printf("[PROXY-FAILOVER] Node %s timed out hoac loi: %s. Dang failover sang node khac...%n",
                        backupUrl, e.getMessage());
            }
        }

        // 3. Fallback về Primary (nằm NGOÀI try/catch để lỗi Primary không bị nuốt nhầm là lỗi Backup)
        if (fallbackReason == null) {
            fallbackReason = "Tat ca Backup deu offline/timeout";
            System.out.println("[PROXY-FAILOVER] Tat ca Backup deu offline! Chuyen huong sang Primary.");
        } else {
            System.out.println("                  -> Proxy tu dong fallback sang Primary de lay du lieu moi nhat!");
        }
        return readFromPrimary(key, fallbackReason);
    }

    /** Mọi nhánh fallback về Primary đều đi qua đây => luôn cập nhật lastReadVersions. */
    private KeyValueRecord readFromPrimary(String key, String reason) throws IOException {
        KeyValueRecord record = fetchFromNode(primaryUrl, key);
        if (record == null) {
            missingKeys.add(key);
            cache.remove(key);
            System.out.printf("[PROXY-PRIMARY] Primary xac nhan key '%s' khong ton tai (%s)%n", key, reason);
            return null;
        }
        missingKeys.remove(key);
        System.out.printf("[PROXY-PRIMARY] Doc tu Primary (%s): key='%s', val='%s', v=%d%n",
                reason, key, record.getValue(), record.getVersion());
        return acceptRead(key, record);
    }

    /** Ghi nhận một lần đọc hợp lệ: cập nhật lastReadVersions và cache. */
    private KeyValueRecord acceptRead(String key, KeyValueRecord record) {
        lastReadVersions.merge(key, record.getVersion(), Math::max);
        putCache(key, record.getValue(), record.getVersion(), record.getTimestamp());
        return record;
    }

    // ------------------------------------------------------------------ CACHE

    private void putCache(String key, String value, long version, long timestamp) {
        if (cacheTtlMs <= 0) return;
        cache.put(key, new CacheEntry(value, version, timestamp, System.currentTimeMillis() + cacheTtlMs));
    }

    private KeyValueRecord readFromCache(String key) {
        CacheEntry e = cache.get(key);
        if (e == null) return null;
        long minVersion = Math.max(lastWriteVersions.getOrDefault(key, 0L), lastReadVersions.getOrDefault(key, 0L));
        if (System.currentTimeMillis() >= e.expiresAtMs || e.version < minVersion) {
            cache.remove(key); // hết hạn hoặc cũ hơn ngưỡng nhất quán của phiên
            return null;
        }
        return new KeyValueRecord(key, e.value, e.version, e.timestamp, false);
    }

    public void clearCache() {
        cache.clear();
    }

    // ---------------------------------------------------------- Session context

    public long getLastWriteVersion(String key) {
        return lastWriteVersions.getOrDefault(key, 0L);
    }

    public long getLastReadVersion(String key) {
        return lastReadVersions.getOrDefault(key, 0L);
    }

    // ------------------------------------------------------------------- HTTP

    private String getNextBackupUrl() {
        if (backupUrls.isEmpty()) return primaryUrl;
        int idx = Math.floorMod(backupCursor.getAndIncrement(), backupUrls.size());
        return backupUrls.get(idx);
    }

    private Map<?, ?> postToPrimary(String path, Map<String, String> body) throws IOException {
        URL url = URI.create(primaryUrl + path).toURL();
        HttpURLConnection conn = (HttpURLConnection) url.openConnection();
        conn.setRequestMethod("POST");
        conn.setRequestProperty("Content-Type", "application/json");
        conn.setConnectTimeout(connectTimeoutMs);
        conn.setReadTimeout(readTimeoutMs > 0 ? Math.max(readTimeoutMs, 5000) : 0); // ghi có thể chờ SYNC replication
        conn.setDoOutput(true);
        try (OutputStream os = conn.getOutputStream()) {
            os.write(gson.toJson(body).getBytes(StandardCharsets.UTF_8));
        }
        int code = conn.getResponseCode();
        if (code == 200) {
            return gson.fromJson(readStream(conn.getInputStream()), Map.class);
        }
        throw new IOException("Loi " + path + " tren Primary: HTTP " + code);
    }

    private KeyValueRecord fetchFromNode(String nodeUrl, String key) throws IOException {
        String q = URLEncoder.encode(key, StandardCharsets.UTF_8);
        URL url = URI.create(nodeUrl + "/api/get?key=" + q).toURL();
        HttpURLConnection conn = (HttpURLConnection) url.openConnection();
        conn.setRequestMethod("GET");
        conn.setConnectTimeout(connectTimeoutMs);
        conn.setReadTimeout(readTimeoutMs);

        int code = conn.getResponseCode();
        if (code == 200) {
            Map<?, ?> resp = gson.fromJson(readStream(conn.getInputStream()), Map.class);
            String val = (String) resp.get("value");
            long version = ((Number) resp.get("version")).longValue();
            long ts = resp.get("timestamp") instanceof Number ? ((Number) resp.get("timestamp")).longValue()
                    : System.currentTimeMillis();
            return new KeyValueRecord(key, val, version, ts, false);
        } else if (code == 404) {
            return null;
        }
        throw new IOException("HTTP " + code);
    }

    private String readStream(InputStream is) throws IOException {
        try (BufferedReader br = new BufferedReader(new InputStreamReader(is, StandardCharsets.UTF_8))) {
            StringBuilder sb = new StringBuilder();
            String line;
            while ((line = br.readLine()) != null) sb.append(line);
            return sb.toString();
        }
    }
}
