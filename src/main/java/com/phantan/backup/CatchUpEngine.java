package com.phantan.backup;

import com.google.gson.Gson;
import com.phantan.common.CatchUpRequest;
import com.phantan.common.CatchUpResponse;
import com.phantan.common.ConsoleColor;
import com.phantan.common.KeyValueRecord;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.URI;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

/**
 * CatchUpEngine - Động cơ tự phục hồi dữ liệu khi node khởi động lại sau crash.
 *
 * Căn cứ lý thuyết phân tán:
 * 1. Anti-Entropy Protocol (Tanenbaum Sec 7.4 - Quản lý bản sao):
 *    Cơ chế đồng bộ trạng thái giữa các bản sao để phát hiện và bù đắp các cập nhật bị thiếu.
 * 2. Crash-Recovery via Log Replay (Tanenbaum Chapter 8 - Fault Tolerance):
 *    Node sau khi sống lại sẽ xác định checkpoint cục bộ (local version) và xin Primary
 *    danh sách Delta Updates để replay tuần tự vào kho dữ liệu.
 * 3. Exponential Backoff Retry:
 *    Cơ chế thử lại thông minh với độ trễ tăng theo hàm mũ (1s, 2s, 4s...) khi Primary đang bận
 *    hoặc mạng chập chờn, chống gây quá tải cho cụm phân tán (Thundering Herd Problem).
 */
public class CatchUpEngine {
    private final String replicaId;
    private final LocalStorage localStorage;
    private final String primaryUrl;
    private final Gson gson;
    private final ScheduledExecutorService scheduler;
    private Consumer<String> stateChangeListener;

    public CatchUpEngine(String replicaId, LocalStorage localStorage, String primaryUrl) {
        this.replicaId = replicaId;
        this.localStorage = localStorage;
        this.primaryUrl = primaryUrl.endsWith("/") ? primaryUrl.substring(0, primaryUrl.length() - 1) : primaryUrl;
        this.gson = new Gson();
        this.scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "CatchUpScheduler-" + replicaId);
            t.setDaemon(true);
            return t;
        });
    }

    public void setStateChangeListener(Consumer<String> listener) {
        this.stateChangeListener = listener;
    }

    private void notifyState(String newState) {
        if (stateChangeListener != null) {
            stateChangeListener.accept(newState);
        }
    }

    /**
     * Mặc định thực hiện Catch-Up với cơ chế Exponential Backoff (3 lần thử)
     */
    public synchronized boolean performCatchUp() {
        return performCatchUpWithRetry(3, 1000);
    }

    /**
     * Thực hiện Catch-Up có cơ chế Retry & Exponential Backoff:
     * Nếu Primary chưa sẵn sàng hoặc rớt mạng tạm thời, tự động thử lại sau delay * 2.
     *
     * @param maxRetries Số lần thử tối đa
     * @param initialDelayMs Thời gian chờ ban đầu (ms)
     */
    public synchronized boolean performCatchUpWithRetry(int maxRetries, long initialDelayMs) {
        // Thời gian chờ tăng theo lũy thừa của 2 (1s -> 2s -> 4s...) khi Primary chưa sẵn sàng
        long currentDelay = initialDelayMs;

        for (int attempt = 1; attempt <= maxRetries; attempt++) {
            System.out.println("======================================================================");
            if (attempt > 1) {
                System.out.printf(ConsoleColor.yellow("[CATCH-UP-RETRY] Thu lai lan %d/%d (Cho %d ms truoc do)...%n"),
                        attempt, maxRetries, currentDelay / 2);
            }

            // Thực thi một chu trình bắt tay Anti-Entropy tới Primary
            boolean success = executeCatchUpOnce();
            if (success) {
                return true;
            }

            if (attempt < maxRetries) {
                System.out.printf(ConsoleColor.yellow("[CATCH-UP-BACKOFF] Primary tam thoi chua phan hoi. Thu lai sau %d ms (Exponential Backoff)...%n"),
                        currentDelay);
                try {
                    Thread.sleep(currentDelay);
                } catch (InterruptedException ignored) {}
                currentDelay *= 2; // Nhân đôi khoảng nghỉ để tránh bão request vào Primary
            }
        }

        System.err.println(ConsoleColor.red(String.format("[CATCH-UP-GIVEUP] Da thu het %d lan nhung khong the dong bo voi Primary.", maxRetries)));
        System.out.println("======================================================================");
        notifyState("ONLINE");
        return false;
    }

    /**
     * Thực hiện một lượt Catch-Up đơn lẻ tới Primary Node
     */
    private boolean executeCatchUpOnce() {
        // Bước 1: Đọc version cục bộ trên đĩa (Checkpoint trước khi crash)
        long localVersion = localStorage.getCurrentVersion();
        System.out.printf(ConsoleColor.cyan("[CATCH-UP] [START] Node '%s' bat dau Anti-Entropy Catch-Up voi Primary (%s)%n"),
                replicaId, primaryUrl);
        System.out.printf("[CATCH-UP] Trang thai tren dia hien tai: version = %s (Tong keys: %d)%n",
                ConsoleColor.bold("v" + localVersion), localStorage.getActiveKeysCount());

        // Chuyển trạng thái Replica sang CATCHING_UP để hiển thị trên Monitor
        notifyState("CATCHING_UP");

        try {
            // Bước 2: Gửi gói tin CatchUpRequest(replicaId, fromVersion) tới Primary qua HTTP POST /api/catchup
            URL url = URI.create(primaryUrl + "/api/catchup").toURL();
            HttpURLConnection conn = (HttpURLConnection) url.openConnection();
            conn.setRequestMethod("POST");
            conn.setRequestProperty("Content-Type", "application/json; charset=UTF-8");
            conn.setRequestProperty("Accept", "application/json");
            conn.setConnectTimeout(3000);
            conn.setReadTimeout(5000);
            conn.setDoOutput(true);

            // fromVersion = checkpoint cục bộ; Primary sẽ trích xuất các bản ghi có version > fromVersion
            CatchUpRequest req = new CatchUpRequest(replicaId, localVersion);
            String reqBody = gson.toJson(req);

            try (OutputStream os = conn.getOutputStream()) {
                os.write(reqBody.getBytes(StandardCharsets.UTF_8));
                os.flush();
            }

            int responseCode = conn.getResponseCode();
            if (responseCode != 200) {
                System.err.printf(ConsoleColor.red("[CATCH-UP-ERROR] Primary tra ve ma HTTP loi: %d%n"), responseCode);
                return false;
            }

            // Bước 3: Giải mã CatchUpResponse chứa danh sách Delta Updates bị lỡ từ WAL của Primary
            StringBuilder responseBuilder = new StringBuilder();
            try (BufferedReader br = new BufferedReader(new InputStreamReader(conn.getInputStream(), StandardCharsets.UTF_8))) {
                String line;
                while ((line = br.readLine()) != null) {
                    responseBuilder.append(line);
                }
            }

            CatchUpResponse resp = gson.fromJson(responseBuilder.toString(), CatchUpResponse.class);
            if (resp == null || !resp.isSuccess()) {
                String msg = (resp != null) ? resp.getMessage() : "Response null";
                System.err.printf(ConsoleColor.red("[CATCH-UP-WARN] Primary thong bao khong the sync: %s%n"), msg);
                return false;
            }

            List<KeyValueRecord> missingRecords = resp.getMissingRecords();
            long remoteTargetVersion = resp.getToVersion();

            // Trường hợp không có bản ghi lệch -> Node đã đạt đồng bộ với Primary
            if (missingRecords == null || missingRecords.isEmpty()) {
                if (remoteTargetVersion <= localVersion) {
                    System.out.printf(ConsoleColor.green("[CATCH-UP-DONE] Node da o trang thai moi nhat (v%d). Khong co ban ghi nao bi thieu!%n"),
                            localVersion);
                } else {
                    System.out.printf("[CATCH-UP-INFO] Primary o v%d nhung khong co ban ghi lech.%n", remoteTargetVersion);
                }
                notifyState("SYNCHRONIZED");
                System.out.println("======================================================================");
                return true;
            }

            // Bước 4: Phát hiện khoảng trống dữ liệu (Delta Gap) -> Tiến hành Replay tuần tự theo version
            System.out.println(ConsoleColor.yellow("----------------------------------------------------------------------"));
            System.out.printf(ConsoleColor.yellow("[CATCH-UP] [GAP DETECTED] Phat hien lech du lieu sau Crash!%n"));
            System.out.printf("           - Local Checkpoint: %s%n", ConsoleColor.bold("v" + localVersion));
            System.out.printf("           - Primary Target  : %s%n", ConsoleColor.bold("v" + remoteTargetVersion));
            System.out.printf("           - So ban ghi bu   : %s ban ghi%n", ConsoleColor.bold(String.valueOf(missingRecords.size())));

            for (KeyValueRecord r : missingRecords) {
                System.out.printf("           " + ConsoleColor.cyan("-> Replaying Log:") + " key='%s', val='%s', v=%d (isDeleted=%s)%n",
                        r.getKey(), r.getValue(), r.getVersion(), r.isDeleted());
            }

            // Bước 5: Nạp lô bản ghi vào LocalStorage (ghi WAL + cập nhật Snapshot nguyên tử) và chuyển trạng thái SYNCHRONIZED
            int applied = localStorage.applyBatch(missingRecords);

            long updatedVersion = localStorage.getCurrentVersion();
            System.out.println(ConsoleColor.yellow("----------------------------------------------------------------------"));
            System.out.printf(ConsoleColor.green("[CATCH-UP] [SUCCESS] Da bu thanh cong %d ban ghi! Version hien tai da dat: %s%n"),
                    applied, ConsoleColor.bold("v" + updatedVersion));
            System.out.printf(ConsoleColor.green("[CATCH-UP] Trang thai Node '%s': [SYNCHRONIZED]%n"), replicaId);
            System.out.println("======================================================================");

            notifyState("SYNCHRONIZED");
            return true;
        } catch (Exception e) {
            System.err.printf(ConsoleColor.red("[CATCH-UP-ERROR] Khong the ket noi den Primary tai %s: %s%n"), primaryUrl, e.getMessage());
            return false;
        }
    }

    /**
     * Bật luồng đồng bộ Anti-Entropy định kỳ trong nền (Background Heartbeat / Sync)
     */
    public void startPeriodicSync(int intervalSeconds) {
        scheduler.scheduleWithFixedDelay(() -> {
            try {
                performCatchUp();
            } catch (Exception ignored) {}
        }, intervalSeconds, intervalSeconds, TimeUnit.SECONDS);
        System.out.printf(ConsoleColor.cyan("[CATCH-UP] Da khoi chay Anti-Entropy Sync ngam moi %d giay.%n"), intervalSeconds);
    }

    public void stop() {
        scheduler.shutdown();
    }
}
