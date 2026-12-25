# Fault-Tolerant Replicated Key-Value Store (Track C)

> **Học phần:** Các Hệ Thống Phân Tán  
> **Căn cứ lý thuyết:** *Distributed Systems: Principles and Paradigms* (Andrew S. Tanenbaum, Maarten van Steen) — Lecture 02, 06, 07, 08 | Chapter 5 & Chapter 7 (Sec. 7.1–7.5).

---

## 1. Kiến Trúc Tổng Thể

Hệ thống là cụm lưu trữ Khóa – Giá trị phân tán chịu lỗi theo mô hình **Primary-Backup Replication**, gồm 1 Node Chủ (`8001`), 2 Node Bản sao (`8002`, `8003`), thư viện **Smart Client Proxy** và **Web Dashboard** giám sát trực quan:

```mermaid
graph TD
    Proxy["Smart Client Proxy<br/>(Student 3 - Client Middleware)"]
    Primary["Primary Node<br/>(Student 1 - Port 8001)"]
    Backup1["Backup Replica 1<br/>(Student 2 - Port 8002)"]
    Backup2["Backup Replica 2<br/>(Student 2 - Port 8003)"]
    UI["Web Dashboard<br/>(dashboard/index.html)"]

    Proxy -->|"PUT / DELETE"| Primary
    Proxy -.->|"GET (Cache / Consistency / Failover)"| Backup1
    Proxy -.->|"GET (Cache / Consistency / Failover)"| Backup2
    Primary -->|"Replicate (SYNC / ASYNC)"| Backup1
    Primary -->|"Replicate (SYNC / ASYNC)"| Backup2
    Backup2 ==="Catch-Up Recovery (/api/catchup)"===> Primary
    UI -.->|"Monitor & Control"| Primary
    UI -.->|"Monitor & Control"| Backup1
    UI -.->|"Monitor & Control"| Backup2
```

---

## 2. Phân Chia Module & Thành Phần Cốt Lõi

| Module | Package & Lớp chính | Trách nhiệm kỹ thuật |
|---|---|---|
| **Dùng chung** | `com.phantan.common`<br>`KeyValueRecord`, `CatchUpRequest`, `CatchUpResponse`, `NodeStatus`, `ConsoleColor` | Mô hình bản ghi (`key`, `value`, `version`, `timestamp`, `isDeleted`, `requestId`, `epoch`) và gói tin đồng bộ HTTP/JSON. |
| **Student 1** | `com.phantan.primary`<br>`PrimaryServer`, `WriteCoordinator`, `ReplicaQueue`, `WalStore`, `VersionCounter`, `VersionStamp`, `WriteOrderGuard` | **Primary Node & Write Protocol:** Tiếp nhận `PUT`/`DELETE`/`GET`, cấp phát version đơn điệu (`v1, v2...`), ghi WAL bền vững (`fsync`), điều phối hàng đợi FIFO sang Backup theo chế độ `SYNC` (quorum `W`) hoặc `ASYNC`, chống trùng `requestId` và fencing theo `epoch`. |
| **Student 2** | `com.phantan.backup`<br>`BackupServer`, `LocalStorage`, `CatchUpEngine` | **Backup Replicas & Catch-Up Recovery:** Lưu trữ bền vững qua Snapshot (`store.json` ghi bằng `ATOMIC_MOVE`) và nhật ký NDJSON (`wal.log`), chặn bản ghi cũ (`SKIPPED_STALE`), Tombstone delete, phát hiện thiếu bản ghi và tự động Catch-Up qua `POST /api/catchup` khi khởi động lại hoặc phát hiện lỗ hổng version. |
| **Student 3** | `com.phantan.client_proxy`<br>`SmartClientProxy`, `ConsistencyValidator`, `ProxyDemoApp` | **Smart Client Proxy (Hình 3-10):** Duy trì ngữ cảnh phiên (`lastWriteVersions`, `lastReadVersions`), bảo đảm *Read-Your-Writes* & *Monotonic Reads*, bộ nhớ đệm đọc cục bộ (*Local Read Cache* TTL 5s) và tự động *Failover* khi Backup timeout hoặc sập. |
| **UI & Mock** | `dashboard/index.html`, `com.phantan.mock.MockPrimaryServer` | Giao diện Web quan sát trạng thái cụm thời gian thực và Primary giả lập phục vụ kiểm thử độc lập. |

---

## 3. Giao Thức HTTP/JSON Giữa Các Node

### Primary Node (Port `8001`)
- `POST /api/put` — Ghi/cập nhật `{ "key", "value", "requestId?" }`, trả về `version`, `replicationMode`, `latencyMs`.
- `POST /api/delete` — Xóa `{ "key" }` bằng bản ghi Tombstone (`isDeleted = true`).
- `GET /api/get?key=...` — Đọc trực tiếp bản ghi mới nhất từ Primary (phục vụ fallback).
- `POST /api/mode?mode=SYNC|ASYNC` — Chuyển đổi chế độ nhân bản.
- `POST /api/catchup` — Nhận `CatchUpRequest { replicaId, fromVersion, targetVersion }`, trích xuất các bản ghi bị thiếu từ WAL.
- `GET /api/status`, `GET /api/wal`, `GET /role`, `GET /health`, `POST /api/clear` — Giám sát, kiểm tra liveness/epoch và reset dữ liệu.

### Backup Nodes (Port `8002`, `8003`)
- `GET /api/get?key=...` — Đọc giá trị kèm `version` và `nodeVersion`.
- `POST /api/replicate` — Tiếp nhận bản ghi từ Primary, ghi đĩa và phản hồi `ACK` hoặc `SKIPPED_STALE`.
- `POST /api/catchup` — Kích hoạt thủ công quá trình Catch-Up tới Primary.
- `GET /api/status`, `GET /api/data` — Báo cáo trạng thái (`ONLINE`, `CATCHING_UP`, `SYNCHRONIZED`, `SIMULATING_LAG`) và dữ liệu trên đĩa.
- `POST /api/admin/delay?ms=...`, `POST /api/admin/crash`, `POST /api/admin/compact`, `POST /api/admin/clear` — Giả lập trễ mạng, sự cố crash, nén WAL và xóa dữ liệu.

---

## 4. Cài Đặt, Khởi Chạy & Kiểm Thử

### Yêu cầu môi trường
- **Java:** JDK 17+
- **Maven:** 3.8+

### Biên dịch và chạy kiểm thử tự động
```powershell
# Chạy toàn bộ Unit Test & Integration Test (Student 1 & Student 2)
mvn test

# Chạy 5 tình huống kiểm chứng tự động của Smart Client Proxy (Student 3)
mvn -Pproxy exec:java
```

### Khởi chạy cụm thực tế (PowerShell)
Khởi chạy Primary trước, sau đó khởi chạy hai Backup Replica và mở Dashboard:
```powershell
# Terminal 1 — Primary Node (Port 8001, cấu hình W=1 hỗ trợ kịch bản chịu lỗi 1 Backup)
mvn -Pprimary exec:java

# Terminal 2 — Backup Replica 1 (Port 8002)
mvn -Pbackup1 exec:java

# Terminal 3 — Backup Replica 2 (Port 8003)
mvn -Pbackup2 exec:java

# Mở Web Dashboard
Start-Process "dashboard\index.html"

# Terminal 4 (tùy chọn) — Chạy SmartClientProxy trực tiếp trên cụm 8001–8003
mvn -Pproxy-live exec:java
```

---

## 5. Kịch Bản Demo Theo Từng Module

1. **Kịch bản 1 — Student 1 (`SYNC` vs `ASYNC` & `DELETE`):**
   - Chọn **`Mode: SYNC`** $\to$ bấm **`+ Ghi 1 Key (PUT)`**: Primary chờ Backup phản hồi `ACK` mới trả kết quả (`latencyMs` cao hơn), cả cụm đồng bộ ngay lập tức.
   - Chọn **`Mode: ASYNC`** $\to$ bấm **`+ Ghi 1 Key (PUT)`**: Primary ghi WAL và trả kết quả tức thì, đẩy bản sao ngầm sang Backup.
   - Bấm **`- Xóa Key (DELETE)`**: Primary phát hành bản ghi Tombstone `DELETED` và đồng bộ sang các Backup.

2. **Kịch bản 2 — Student 2 (`Crash & Catch-Up Recovery`):**
   - Bấm **`1. Ghi 5 Bản Ghi Ban Đầu (v1 → v5)`**: Cả cụm đồng bộ tại `v5`; dữ liệu được lưu xuống `store.json` và `wal.log` trong `data_backup-2_8003/`.
   - Bấm **`2. Mô Phỏng Sự Cố Backup 2 (v5)`** (hoặc dừng Terminal 3): Backup 2 chuyển trạng thái `OFFLINE` tại `v5`.
   - Bấm **`3. Primary Ghi Tiếp 5 Bản Ghi (v6 → v10)`**: Primary và Backup 1 lên `v10`, cụm vẫn duy trì khả năng ghi (*High Availability*).
   - Khởi động lại Backup 2 (`mvn -Pbackup2 exec:java`): Node tự khôi phục checkpoint `v5` từ đĩa, gửi `CatchUpRequest` tới Primary, replay tuần tự `v6 → v10` và chuyển sang **`SYNCHRONIZED`** ở `v10`.

3. **Kịch bản 3 — Student 3 (`Smart Client Proxy`):**
   - Chạy `mvn -Pproxy exec:java` để kiểm chứng đủ 5 tình huống: *Local Cache Hit* (TTL + vô hiệu hóa khi `delete()`), *Read-Your-Writes Violation & Fallback*, *Monotonic Reads Violation & Fallback*, *Remote Delete*, và *Automatic Failover* khi Backup timeout hoặc ngắt kết nối.
