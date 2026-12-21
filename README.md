<div align="center">
  <img src="docs/logo-baihe.png" width="180" alt="台灣百合 Baihe Logo" />
  <h1>台灣百合 Baihe v0.1.0</h1>
  <p><strong>台灣花卉系列 #1 ・ 獨立純 Rust 跨平台後量子雙向訊息與監控告警總線</strong></p>
  <p>零中心聊天伺服器 ・ 零 Firebase / FCM ・ 零 OpenSSL ・ 跨 NAT/5G QUIC 直連 ・ 後量子混合雙棘輪</p>
</div>

<p align="center">
  <img src="docs/baihe-hero.jpg" alt="台灣百合 Baihe Hero Banner" width="100%" />
</p>

**台灣百合（Baihe）** 是「台灣花卉系列・獨立純 Rust 跨平台實用軟體」的第一彈（與台灣野生動物系列 PostgreSQL 擴充清楚區隔）。專為 **1 台地端伺服器對多支 Android 裝置** 的系統監控告警、PG 19 資料庫事件推播、一鍵簽核回覆與雙向端對端安全通訊打造。

---

## 核心特色

1. **零外部推播平台依賴**：無須串接 Google Firebase (FCM)、LINE API 或簡訊閘道；地端伺服器不必開外網連接埠或申請固定公網 IP，即可透過純 Rust QUIC 打洞穿透家用 NAT、企業 NAT 與 5G 電信 CGNAT 直連 Android 手機。
2. **雙層後量子防護與零 OpenSSL**：傳輸層採用 iroh 0.35 純 Rust QUIC（Ed25519 公鑰即節點身分），應用層整合黑翅鳶 [heichiyuan-core](https://github.com/bunko666-cloud/heichiyuan) 混合後量子雙棘輪（`X25519 + ML-KEM-768 / XChaCha20-Poly1305`），每次來回互動推進一次 `dh_step` 並將 `baihe:<from>-><to>` 綁入 AAD 防重放。編譯產物經 `ldd` 驗證 **0 OpenSSL / 0 libcrypto** 動態連結。
3. **1 對 N 註冊綁定與離線 Outbox 自動補發**：Android 裝置僅需貼上或掃描伺服器 Node Ticket 綁定一次。在線時毫秒級直推（`delivered`）；手機斷網或休眠時自動寫入 `outbox.json`（`queued_offline`），待手機重連報到即自動補發並更新狀態。
4. **互動式按鈕回覆**：信封結構支援自訂 `topic`、`level`（`info` / `warn` / `critical`）與 `actions`（例如 `["確認收到", "批准", "駁回"]`），手機端收到系統通知後一鍵回傳後量子加密決策。
5. **可選自建牽線節點**：預設透過無狀態公開 Relay 協助 NAT 打洞，若企業環境要求 100% 獨立部署，只需加上 `--relay-url https://your-relay.example.com` 即可切換自建 `iroh-relay`。

---

## 即時網頁控制台實拍（Chrome 實機截圖）

以下為 `baihe-server` 與 `Android-A56` 實機配對、接收 PostgreSQL 19.0 `monitor.pg` 嚴重告警、回傳「確認收到」按鈕決策（`dh_step=2`）並完成 `approval.pay` 簽核推播後的真實網頁控制台畫面：

![台灣百合 Baihe 網頁控制台實機截圖](docs/baihe-console-live.png)

---

## PostgreSQL 19.0 × Baihe 實機五階段量測紀錄

於本機 Debian Linux + PostgreSQL 19.0 + 雙節點 `baihe-server` 實機量測（2026-12-21 臺北時間）：

| 階段 | 測試項目 | 路徑 / 狀態 | 棘輪步數 | 實測延遲 |
| :--- | :--- | :--- | :---: | ---: |
| Stage 1 | 裝置配對註冊（Android-A56 -> Rocky2-Baihe） | `direct` | - | 4.50 ms |
| Stage 2a | PG 19 `INSERT INTO baihe_outbox` + `NOTIFY` 觸發 | `pg_notify` | - | 50.86 ms |
| Stage 2b | `POST /api/push` 在線後量子直推（`critical`） | `delivered` / `direct` | `dh_step=1` | 4.74 ms |
| Stage 3 | 手機一鍵按鈕回覆（`確認收到`） | `direct` | `dh_step=2` | 2.98 ms |
| Stage 4 | 目標離線推播自動寫入 Outbox 暫存 | `queued_offline` | - | 6002.25 ms（含 6 s 探測逾時） |
| Stage 5 | 目標重連註冊後自動補發 Outbox | `delivered` / `direct` | `dh_step=1` | 112.40 ms |

---

## 專案架構

- `crates/baihe-core`：純 Rust 核心節點（iroh 0.35 QUIC 傳輸、`heichiyuan-core` 後量子混合雙棘輪、裝置註冊表、離線 Outbox 持久化與自動補發）
- `crates/baihe-server`：單一執行檔 Linux 伺服器（內建零 CDN 中文暗色網頁控制台、SVG QR Code、`POST /api/push` HTTP API、`--self-test` 5 階段自動化驗收）
- `crates/baihe-android`：Android arm64-v8a Rust JNI 橋接函式庫（零 OpenSSL）
- `android/`：Android 原生客戶端專案（套件名 `tw.rustboy.baihe`，前景保活服務、系統通知列推播與一鍵回覆按鈕）
- `pg-bridge/baihe-pg-notify.sql`：PostgreSQL `LISTEN/NOTIFY` 觸發器橋接 SQL 範本

---

## 快速開始

### 1. 下載執行檔或從原始碼編譯

從 [GitHub Releases](https://github.com/bunko666-cloud/baihe/releases) 下載 Linux x86_64 執行檔與 Android arm64-v8a APK，或自行編譯：

```bash
cargo build --release -p baihe-server
./target/release/baihe-server --self-test
```

啟動伺服器並開啟網頁控制台：

```bash
./target/release/baihe-server --web 0.0.0.0:8788 --name Rocky2-Baihe --data-dir ./baihe-data
```

### 2. 驗證零 OpenSSL 依賴

```bash
ldd ./target/release/baihe-server
# 僅連結 linux-vdso / libgcc_s / libm / libc，不含 libssl 或 libcrypto
```

### 3. 透過 HTTP API 推播告警與一鍵按鈕

```bash
curl -s -X POST http://127.0.0.1:8788/api/push \
  -H "Content-Type: application/json" \
  -d '{
    "target": "Android-A56",
    "topic": "monitor.pg",
    "level": "critical",
    "title": "PG 19 主庫連線數水位偏高 (92%)",
    "body": "活躍連線達 92%，請確認是否清理閒置連線。",
    "actions": ["確認收到", "批准", "駁回"]
  }'
```

### 4. 串接 PostgreSQL 19 LISTEN/NOTIFY

匯入 [`pg-bridge/baihe-pg-notify.sql`](pg-bridge/baihe-pg-notify.sql) 建立 `baihe_outbox` 表與 `trg_baihe_outbox` 觸發器，監聽 `baihe_outbox` 頻道並將 JSON payload 轉送至 `http://127.0.0.1:8788/api/push`，即可讓任何資料庫交易或監控排程安全推播至指定 Android 手機。

### 5. Android 端安裝

1. 從 Releases 下載 `baihe-v0.1.0-android-arm64-v8a.apk` 安裝至 Android arm64 裝置並允許系統通知權限。
2. 貼上伺服器控制台的 Node Ticket，點選「綁定並同步」。
3. 建議於系統設定將「台灣百合 Baihe」的電池用量設為「不受限制」，以維持前景保活服務穩定接收即時告警。

---

## 授權條款

雙重授權：[MIT](LICENSE) OR [Apache-2.0](LICENSE)。
