# Fault-Tolerant Replicated Key-Value Store (Track C)

> **Học phần:** Các Hệ Thống Phân Tán (Distributed Systems)  
> **Căn cứ lý thuyết:** *Distributed Systems: Principles and Paradigms* (Andrew S. Tanenbaum, Maarten van Steen) — Lecture 02, 06, 07, 08 | Chapter 5 & Chapter 7 (Sec. 7.1–7.5), Chapter 8 (Fault Tolerance).

---

## 1. Kiến Trúc Tổng Thể Cụm Phân Tán

Hệ thống là cụm lưu trữ Khóa – Giá trị phân tán chịu lỗi hoạt động theo mô hình **Primary-Backup Replication**, bao gồm 1 Node Chủ (Primary), 2 Node Bản sao (Backup Replicas), 1 thư viện Smart Client Proxy và 1 Web Dashboard giám sát trực quan:

```mermaid
graph TD
    Client["Smart Client Proxy<br/>(Student 3 - Middleware Library)"]
    Primary["Primary / Coordinator Node<br/>(Student 1 - Port 8001)"]
    Backup1["Backup Replica 1<br/>(Port 8002)"]
    Backup2["Backup Replica 2<br/>(Student 2 - Port 8003)"]
    Dashboard["Web Dashboard UI<br/>(dashboard/index.html)"]

    Client -->|"1. PUT / DELETE"| Primary
    Client -.->|"4. GET (Read-Your-Writes / Monotonic Reads)"| Backup1
    Client -.->|"4. GET (Read-Your-Writes / Monotonic Reads)"| Backup2
    Primary -->|"2. Replicate Stream (SYNC / ASYNC)"| Backup1
    Primary -->|"2. Replicate Stream (SYNC / ASYNC)"| Backup2
    Backup2 ==="3. Anti-Entropy Catch-Up Recovery"===> Primary
    Dashboard -.->|"Poll status & live data"| Primary
    Dashboard -.->|"Poll status & live data"| Backup1
    Dashboard -.->|"Poll status & live data"| Backup2
```

---

## 2. Cấu Trúc Dự Án & Phân Chia Module

| Thành viên | Package | Thành phần chính | Trách nhiệm kỹ thuật |
|---|---|---|---|
| **Common** | `com.phantan.common` | `KeyValueRecord`, `CatchUpRequest`, `CatchUpResponse`, `NodeStatus`, `ConsoleColor` | Định nghĩa mô hình dữ liệu chuẩn, gói tin giao tiếp HTTP/JSON và tiện ích hiển thị log. |
| **Student 1** | `com.phantan.primary` | `PrimaryServer`, `WriteCoordinator`, `VersionCounter` | **Primary / Coordinator Node & Write Protocol:** Tiếp nhận `PUT`/`DELETE`, cấp phát version đơn điệu (`v1, v2, v3...`), điều phối nhân bản `SYNC`/`ASYNC`, duy trì WAL và phục vụ `/api/catchup`. |
| **Student 2** | `com.phantan.backup` | `BackupServer`, `LocalStorage`, `CatchUpEngine` | **Backup Replica Nodes & Catch-Up Recovery:** Lưu trữ đĩa bền vững (`store.json` + `wal.log` + Atomic Move), xử lý luồng replication, từ chối bản ghi cũ (stale), Tombstone delete, tự động Catch-Up phục hồi sau crash. |
| **Student 3** | `com.phantan.client_proxy` | `SmartClientProxy`, `ConsistencyValidator`, `ProxyDemoApp` | **Smart Client Proxy & Client-Centric Consistency:** Middleware theo Hình 3-10 (Tanenbaum), duy trì `LastWriteVersion` & `LastReadVersion`, bảo đảm *Read-Your-Writes* & *Monotonic Reads*, local read cache và tự động failover khi timeout. |
| **Mock / Test / UI** | `com.phantan.mock`, `dashboard/`, `src/test/` | `MockPrimaryServer`, `index.html`, `LocalStorageTest`, `BackupRecoveryIntegrationTest` | Node giả lập phục vụ kiểm thử độc lập, giao diện Web quan sát trạng thái cụm và bộ kiểm thử tự động JUnit 5. |

---

## 3. Yêu Cầu Kỹ Thuật Chi Tiết Từng Module

### 3.1. Student 1 — Primary / Coordinator Node & Write Protocol (`com.phantan.primary`)

**Yêu cầu chức năng:**
1. **Tiếp nhận cập nhật:** Cung cấp endpoint `POST /api/put` và `POST /api/delete` tại cổng `8001`.
2. **Đánh số phiên bản đơn điệu (Monotonic Version Counter):** `VersionCounter` cấp phát số thứ tự tăng dần tuyệt đối (`v1, v2, v3...`) để thiết lập *Total Ordering*, tránh phụ thuộc vào đồng hồ vật lý.
3. **Nhân bản cấu hình được (SYNC / ASYNC):** `WriteCoordinator` hỗ trợ chuyển đổi qua `POST /api/mode?mode=SYNC|ASYNC`:
   - `SYNC`: Chờ phản hồi `ACK` từ các Backup Replica rồi mới trả kết quả về Client (ưu tiên *Strong Consistency*).
   - `ASYNC`: Ghi vào Primary và trả kết quả về Client ngay, đẩy bản ghi sang các Backup ở luồng nền (ưu tiên *Low Latency*).
4. **Duy trì Write-Ahead Log (WAL) & Catch-Up:** Lưu lịch sử các bản ghi đã commit vào `walLog` và xử lý `POST /api/catchup` trả về các bản ghi có `version > fromVersion`.

**Các hạng mục cần hoàn thiện để tích hợp toàn cụm:**
- Bổ sung handler `GET /api/get?key=...` trên `PrimaryServer` (và `MockPrimaryServer`) để `SmartClientProxy` của Student 3 có thể đọc fallback trực tiếp từ Primary khi Backup bị trễ hoặc offline.
- Trong `WriteCoordinator.replicateSync()`: kiểm tra kết quả từng `CompletableFuture` để thống kê số lượng `ACK` thực tế và trả kèm thông tin `latencyMs` trong phản hồi `/api/put` phục vụ đối chiếu `SYNC` vs `ASYNC`.
- Sử dụng `com.phantan.primary.PrimaryServer` làm node Primary chính thức khi chạy demo toàn cụm.

---

### 3.2. Student 2 — Backup Replica Nodes & Catch-Up Recovery (`com.phantan.backup`)

**Yêu cầu chức năng:**
1. **Lưu trữ bền vững (Local Persistence):** `LocalStorage` kết hợp bảng băm trên RAM (`memTable`) cho truy vấn $O(1)$ với lưu trữ đĩa bền vững gồm Snapshot (`store.json`) và Write-Ahead Log (`wal.log`), kèm hàm nén nhật ký `compactWal()`.
2. **Ghi đĩa nguyên tử (Atomic File Replacement):** Ghi dữ liệu vào tệp tạm `store.json.tmp` trước, sau đó thực hiện `Files.move(..., StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING)` nhằm chống hỏng dữ liệu khi mất điện hoặc tắt tiến trình đột ngột.
3. **Thứ tự đơn điệu, Idempotency & Tombstone:** `applyRecord()` từ chối các bản ghi cũ (`record.getVersion() < existing.getVersion()`) và lưu vết xóa bằng cờ `isDeleted = true` (Tombstone Pattern) để ngăn lỗi hồi sinh dữ liệu cũ khi đồng bộ.
4. **Phục hồi sau sự cố (Catch-Up Recovery / Anti-Entropy):**
   - Khi khởi động lại (`loadFromDisk()`), node nạp lại checkpoint từ `store.json` và replay `wal.log`.
   - `CatchUpEngine` tự động gửi `CatchUpRequest(replicaId, fromVersion)` tới `POST /api/catchup` của Primary (có cơ chế thử lại **Exponential Backoff**: 1s → 2s → 4s), nhận danh sách `missingRecords`, sắp xếp theo version và nạp bù qua `applyBatch()`.
   - Trong luồng replication trực tiếp (`ReplicateHandler`), nếu phát hiện lỗ hổng phiên bản (`record.getVersion() > prevVersion + 1`), node tự động kích hoạt Catch-Up nền.

---

### 3.3. Student 3 — Smart Client Proxy & Client-Centric Consistency (`com.phantan.client_proxy`)

**Yêu cầu chức năng:**
1. **Middleware phía Client (Hình 3-10, Tanenbaum):** `SmartClientProxy` duy trì ngữ cảnh phiên cho từng key gồm `lastWriteVersions` và `lastReadVersions`.
2. **Bảo chứng Read-Your-Writes:** `ConsistencyValidator.checkReadYourWrites()` bảo đảm `readVersion >= lastWriteVersion`. Nếu Backup trả về bản ghi cũ hơn lần ghi gần nhất của Client, Proxy từ chối và đọc lại từ Primary.
3. **Bảo chứng Monotonic Reads:** `ConsistencyValidator.checkMonotonicReads()` bảo đảm `readVersion >= lastReadVersion`, không cho phép đọc giật lùi về phiên bản cũ hơn lần đọc trước.
4. **Local Read Cache:** Lưu đệm kết quả đọc gần đây ngay tại Client (kèm TTL) để giảm số lần gọi mạng lặp lại.
5. **Tự động Failover:** Khi node Backup bị timeout (`connectTimeout` / `readTimeout`) hoặc mất kết nối, Proxy tự động chuyển hướng sang Backup khác hoặc Primary mà ứng dụng không bị gián đoạn.

**Các hạng mục cần hoàn thiện theo đề bài:**
- Bổ sung **Local Read Cache (TTL)** vào `SmartClientProxy.java` (kiểm tra cache còn hạn và thỏa ngưỡng version trước khi gửi HTTP `GET`; cập nhật/vô hiệu hóa cache khi `put`/`delete`).
- Cập nhật `lastReadVersions` tại tất cả các nhánh fallback về Primary trong `SmartClientProxy.get()` và bổ sung phương thức `delete(String key)`.
- Mở rộng `ProxyDemoApp.java` để thực thi đầy đủ 4 tình huống kiểm chứng: *Local Cache Hit*, *Read-Your-Writes Violation & Fallback*, *Monotonic Reads Violation & Fallback*, và *Automatic Failover on Timeout/Crash*.

---

## 4. Hướng Dẫn Cài Đặt & Khởi Chạy

### Yêu cầu môi trường
- **Java:** JDK 17 trở lên
- **Maven:** 3.8+

### Biên dịch và chạy kiểm thử tự động
```powershell
# Biên dịch toàn bộ dự án
mvn clean compile

# Chạy Unit Test độc lập cho LocalStorage (6 test cases)
mvn test -Dtest=LocalStorageTest

# Chạy toàn bộ test (bao gồm Integration Test)
mvn test
```

### Khởi chạy cụm phân tán trên Terminal (PowerShell / CMD)

Mở 3 cửa sổ Terminal riêng biệt tại thư mục gốc dự án:

```powershell
# Terminal 1 — Primary Node (Port 8001)
# Chạy PrimaryServer thật (Student 1 - hỗ trợ SYNC/ASYNC):
mvn exec:java "-Dexec.mainClass=com.phantan.primary.PrimaryServer"
# Hoặc chạy MockPrimaryServer qua profile rút gọn (phục vụ test/demo độc lập Student 2):
mvn -Pprimary exec:java

# Terminal 2 — Backup Replica 1 (Port 8002)
mvn -Pbackup1 exec:java

# Terminal 3 — Backup Replica 2 (Port 8003)
mvn -Pbackup2 exec:java
```

*(Hoặc sử dụng script khởi chạy nhanh trên Windows: `run_all_nodes.bat`, sau đó mở `dashboard/index.html` trên trình duyệt).*

Chạy ứng dụng minh họa Smart Client Proxy (Terminal 4):
```powershell
mvn exec:java "-Dexec.mainClass=com.phantan.client_proxy.ProxyDemoApp"
```

---

## 5. Chuẩn Giao Thức HTTP/JSON Giữa Các Node

### Primary Node (Port `8001`)
| Method & Endpoint | Mô tả | Payload / Tham số |
|---|---|---|
| `POST /api/put` | Ghi hoặc cập nhật key-value, tăng version đơn điệu | `{ "key": "user:101", "value": "Alice" }` |
| `POST /api/delete` | Xóa key bằng bản ghi Tombstone (`isDeleted=true`) | `{ "key": "user:101" }` |
| `POST /api/mode` | Chuyển chế độ nhân bản `SYNC` hoặc `ASYNC` | Query `?mode=SYNC` hoặc `?mode=ASYNC` |
| `POST /api/catchup` | Trích xuất bản ghi bị thiếu từ WAL (`version > fromVersion`) | `CatchUpRequest { replicaId, fromVersion, targetVersion }` |
| `GET /api/status` | Trạng thái node, version hiện tại, tổng số bản ghi | — |
| `GET /api/wal` | Xuất toàn bộ Write-Ahead Log | — |
| `POST /api/clear` | Xóa dữ liệu và đặt lại bộ đếm về `v0` | — |

### Backup Nodes (Port `8002`, `8003`)
| Method & Endpoint | Mô tả | Payload / Tham số |
|---|---|---|
| `GET /api/get` | Đọc giá trị kèm `version` và `nodeVersion` | Query `?key=...` |
| `POST /api/replicate` | Nhận bản ghi nhân bản từ Primary và ghi đĩa | `KeyValueRecord` JSON |
| `POST /api/catchup` | Kích hoạt thủ công quá trình Catch-Up tới Primary | — |
| `GET /api/status` | Báo cáo trạng thái (`ONLINE`, `CATCHING_UP`, `SYNCHRONIZED`, `SIMULATING_LAG`) | — |
| `GET /api/data` | Xuất toàn bộ dữ liệu hiện có trong `LocalStorage` | — |
| `POST /api/admin/delay` | Giả lập độ trễ mạng (ms) phục vụ kiểm thử | Query `?ms=3000` |
| `POST /api/admin/compact` | Nén `wal.log` sau khi đã checkpoint `store.json` | — |
| `POST /api/admin/crash` | Giả lập sự cố dừng node đột ngột | — |
| `POST /api/admin/clear` | Xóa sạch dữ liệu lưu trữ trên đĩa và RAM | — |

---

## 6. Kịch Bản Demo Bảo Vệ Cho 3 Thành Viên

### Kịch bản 1 (Student 1): Nhân bản Đồng bộ (SYNC) vs Bất đồng bộ (ASYNC)
1. **Chuyển chế độ `SYNC`:** Gửi `POST http://localhost:8001/api/mode?mode=SYNC`.
2. **Ghi dữ liệu (`PUT`):** Gửi `POST http://localhost:8001/api/put` với `{"key": "order:1", "value": "Paid"}`.  
   - *Output:* Primary gán `v1`, chờ các Backup phản hồi `ACK` mới trả về HTTP 200; toàn cụm đồng thời đạt `v1` (*Strong Consistency*).
3. **Chuyển chế độ `ASYNC`:** Gửi `POST http://localhost:8001/api/mode?mode=ASYNC`.
4. **Ghi dữ liệu (`PUT`):** Gửi `POST http://localhost:8001/api/put` với `{"key": "order:2", "value": "Shipped"}`.  
   - *Output:* Primary trả về HTTP 200 ngay tức thì với độ trễ thấp, luồng nền đẩy `v2` sang các Backup ngay sau đó (*Low Latency / Eventual Consistency*).
5. **Xóa dữ liệu (`DELETE`):** Gửi `POST http://localhost:8001/api/delete` với `{"key": "order:1"}`.  
   - *Output:* Primary tạo bản ghi Tombstone `v3` (`isDeleted=true`), ghi WAL và nhân bản sang các Backup.

### Kịch bản 2 (Student 2): Sập Node (Crash) & Tự Phục Hồi (Catch-Up Recovery)
1. **Ghi dữ liệu ban đầu (`v1 -> v5`):** Trên Web Dashboard, chọn **Bước 1: Ghi 5 Keys (`v1 -> v5`)**.  
   - *Output:* Primary (`8001`), Backup 1 (`8002`) và Backup 2 (`8003`) cùng đạt `v5`; dữ liệu được ghi xuống `store.json` và `wal.log`.
2. **Giả lập sập Backup 2:** Chọn **Bước 2: Tắt Sập Backup 2** (hoặc nhấn `Ctrl + C` tại Terminal 3).  
   - *Output:* Node Backup 2 dừng hoạt động tại checkpoint `v5`, trạng thái trên Dashboard chuyển sang `OFFLINE`.
3. **Primary ghi tiếp khi Backup 2 offline (`v6 -> v10`):** Chọn **Bước 3: Primary Ghi Tiếp 5 Keys (`Lên v10`)**.  
   - *Output:* Primary và Backup 1 đạt `v10`; Backup 2 vẫn dừng ở `v5` (lệch 5 bản ghi).
4. **Khởi động lại Backup 2:** Chạy lại `mvn -Pbackup2 exec:java` trên Terminal 3.  
   - *Output:*
     - `LocalStorage` khôi phục đúng `v5` từ `store.json` trên đĩa (không mất dữ liệu cũ).
     - `CatchUpEngine` tự động gửi `CatchUpRequest(fromVersion=5)` tới Primary, nhận 5 bản ghi bù (`v6 -> v10`), replay tuần tự xuống đĩa và chuyển trạng thái sang **`SYNCHRONIZED`** ở **`v10`**.

### Kịch bản 3 (Student 3): Smart Client Proxy (Cache, Read-Your-Writes, Monotonic Reads, Failover)
1. **Kiểm tra Local Read Cache:** Gọi `proxy.get(key)` 2 lần liên tiếp trong thời gian TTL.  
   - *Output:* Lần 1 truy vấn qua mạng và lưu cache; lần 2 trả về trực tiếp từ cache cục bộ (`CACHE HIT`).
2. **Kiểm tra Read-Your-Writes:** Client ghi `PUT` một key ở `v_new`, sau đó `GET` rơi vào một Backup có phiên bản cũ hơn `v_new`.  
   - *Output:* Proxy phát hiện `readVersion < lastWriteVersion`, in cảnh báo vi phạm Read-Your-Writes và tự động fallback sang Primary để đọc đúng giá trị `v_new`.
3. **Kiểm tra Monotonic Reads:** Client đã đọc được `v_r` từ một node; lần đọc kế tiếp nhận được bản ghi có `version < v_r` từ node khác chậm hơn.  
   - *Output:* Proxy từ chối dữ liệu cũ hơn `lastReadVersion` và lấy lại dữ liệu mới nhất, bảo đảm không đọc giật lùi.
4. **Kiểm tra Automatic Failover:** Thiết lập lag vượt ngưỡng timeout (`POST http://localhost:8002/api/admin/delay?ms=3000`) hoặc tắt Backup 1 (`8002`), sau đó gọi `proxy.get(key)`.  
   - *Output:* Proxy bắt lỗi timeout/kết nối và tự động chuyển hướng sang Backup 2 (`8003`) hoặc Primary; ứng dụng Client vẫn nhận dữ liệu bình thường.
