# 資料持久化優化 / Storage compatibility handoff

此分支承接 [PR #1](https://github.com/chi860528/hs-ladder-exchange/pull/1) 的 `64d8ccf639cedd6903dade02b8f9c83896c6fb8c`。既有架構、定價、隱私與測試契約見 [refactor-handoff.md](refactor-handoff.md)。

## 範圍與不變條件

- 本機 Twitch 主機仍是原始帳本與價格的唯一權威來源。舊 JSON 仍為預設 backend；SQLite 是顯式可選 backend，而非強制遷移。舊版 Node 不支援 `node:sqlite` 時，預設 JSON 執行方式不因新增模組失效。
- 原資料目錄、舊 JSON、備份、Twitch 認證或配對設定不由本 PR 自動轉換／覆蓋；不觸碰真實服務、正式資料或雲端。
- SQLite 只換持久化 adapter，領域層沿用現有 JSON-shaped ledger/quote/regions。保留事件 ID、未知欄位、同序列與跨季關帳、原始 FIFO、價格、時間和正反方向，沒有重新計價或增加觀賞份額。
- 公開行情與持股仍沿用既有白名單及加密協定；雲端 D1 實際 schema、索引、用量和 receiver 端程式碼未取得，不能假裝本次 PR 已遷移 D1。網站的公開 API 仍可由相同路由讀取。
- 舊亞服瀏覽器歷史與 Demo 資料不混入正式行情；不把 localStorage 強制遷移到 IndexedDB。

## 為何要改

前版 P0 的 JSON afterimage 日誌解決了日常行情與帳本跨檔案寫入不一致；但原匯入工具在部分情況直接複製 inverse 檔然後寫 ledger，不使用日誌。僅檢查固定 localhost 連接埠也不能證明沒有其他 writer。

另外，大型 JSON 需要整檔序列化、hash 與同步寫入；合成 4,000 事件、12,000 行情點、1,000 根日 K 時，依當前序列化規則，一次行情與 regions 同時改變約 7.75 MB（afterimages + journal），一次 ledger 與 inverse 同時改變約 10.82 MB。此數字是合成內容的寫入量估算，不是正式資料、物理磁碟 I/O 或真實效能。SQLite 將可按事件／行情列識別的資料拆成表，以 transaction 保存相互依賴的變動，避免每次重寫大 JSON 主檔。

## 驗收原則

1. 每個變更先跑該模組測試，再跑 `npm run check`；保留既有 55 項檢查及 [歷史模式精確對照](refactor-handoff.md#3-測試與回歸方式)。
2. 故障注入與程序中止只能在測試生成的臨時目錄執行，不連 Twitch 或 Cloudflare。
3. 支援既有 JSON 方式，SQLite 測試包含遷移後資料等價、回退及 stale/混用拒絕；若運行時不支援 SQLite，不能靜默建立空資料庫或回退到可能落後的 JSON。
4. 索引只作未來查詢接入 seam；現階段領域計算仍用原始物件，不宣稱單帳戶已改為 SQL select 或已有線上效能改善。
5. 保留 receiver 舊版同步行為，僅針對可驗證且兼容的發送端降低重複計算。

## 公開資料同步：不更改 D1 協定

[`69e4f13`](https://github.com/lamb-liver/hs-ladder-exchange/commit/69e4f13) 將持股 JSON 大小驗證移到逐筆加密、序列化階段；超過 1,500,000 UTF-8 bytes 時不再加密剩下資料，完全不發送持股 POST，且同步狀態明示超限。沒有分批截斷，因為 receiver 是否接受增量／部分快照尚未確認。

預設仍每 20 秒發布行情與完整加密持股。若維護者在測試接收端確認允許較長持股更新間隔，可選擇 `NAGI_HOLDER_REFRESH_MS=60000`，上限 60 秒，未設定／無效值維持原頻率。行情心跳照常；只有成功發布且整份 ledger、quote、新鮮度未變、沒有將於短期內生效的紀錄時，才可跳過持股發送。資料改變、過期、時間逆行、授權／配對／client ID 改變、傳送失敗或 store 不健康均使原快照失效。

在固定資料的 60 秒模擬中，原有 3 次行情 POST 保留，持股 projection + 加密 + POST 由 3 次降至 1 次（減少 66.7%）。此為發送端呼叫次數，不是 D1 的實際寫入量。兩種查詢方式加密封包的解密 DTO 與原規格一致。新測試：`node stream/public-sync-storage-test.mjs`。

雲端後續：接收端提供去識別 schema、索引／EXPLAIN QUERY PLAN 及讀寫統計後，才設計跨端 revision/增量、原子發布批次、保留時間及索引。不可直接用此 PR 猜測或改動正式 D1。

## P0：匯入與單一 writer

[`50704e3`](https://github.com/lamb-liver/hs-ladder-exchange/commit/50704e3) 讓 Twitch host、舊 JSON 匯入及新 SQLite 移轉在同一資料目錄互斥，各自取得 `nagi-data-writer-v1.lock`；不同 port 也不能重複寫同一目錄。舊匯入工具仍保有原提示、確認 YES、股數核對和備份，若原行情檔不存在，才將舊行情與 ledger 同時加入現有 JSON 交易日誌。已存在的行情不被替換。來源資料檔不修改；為避免同時變更，暫時取得來源目錄鎖，故唯讀舊資料應先複製到可寫的新離線資料夾。

未完成資料移轉、殘留 JSON 交易日誌、SQLite 檔案或 sidecar 均拒絕 JSON 匯入，不自動清空或回退。若程序異常中止，不能直接刪鎖。停止所有相關程式、備份整個資料目錄，再以該目錄為 NAGI_DATA_DIR 執行：

```sh
node stream/data-dir-lock.mjs --recover
```

僅同主機明確確認原 PID 已不存在時可封存舊鎖；其他情形中止，保留原始資料及鎖。成功後保留 `nagi-data-writer-v1.lock.stale-*` 證據，正常啟動完成既有 JSON 或 SQLite 恢復。如 recovery guard 自身遺留、鎖 JSON 破損、PID 被重用或跨主機，需維護者在另存整份資料、確認沒有任何 writer 後人工處理，不能自動忽略。舊版本未參與新鎖協定，仍須依流程停止舊版。

`node stream/data-dir-lock-test.mjs` 實際啟動不同 port 子程序競爭、CLI 路徑核對、正常退出釋放、強制中止後封存、在持久化意圖寫入後中止、既有 journal 恢復、來源資料檔完全一致、既有行情保護、SQLite/未完成遷移拒絕。既有 JSON 日常交易 15 個中止點測試繼續保留。

## SQLite：可選、單一資料庫、保留舊模型

新 `sqlite-market-storage.mjs` 透過 Node 內建 `node:sqlite`（支援版本才載入、無新增 npm 依賴）將 ledger、inverse、regions 置於一個 `nagi-market-v1.sqlite` 檔案，使用一筆 `BEGIN IMMEDIATE` → COMMIT 提交相關變動。預設採 DELETE rollback journal、FULL synchronous，不用 WAL。當時原生 SQLite 3.50.4，SQLite 官方記錄特定多連線 WAL reset bug，因此不強制 WAL（[官方說明](https://sqlite.org/wal.html#walresetbug)）。

### 表與索引

- `documents`、`doc_fields`：保留文件是否存在、欄位序及未拆分 JSON metadata。每個未識別欄位保留原值；missing 與 null 保留差異。
- `ledger_events`、`ledger_switches`、`ledger_resets`、`ledger_confirmations`、`ledger_reward_units`、`ledger_reward_products`、`ledger_imports`：將既有集合拆成按 key/ord 的列，payload 為該筆可回轉的 JSON。Twitch 事件、歷史換邊與其 FIFO legs 的原始內容仍保持；沒有新帳戶語意或改寫歷史。
- `inverse_points`、`inverse_daily_bars`、`region_trackers`：同樣以穩定身份與順序保存逐筆觀測、日K、各區 tracker；序列/關帳及基期等其餘狀態保留 metadata。
- 主鍵、ordinal 及常用 UID／state／時間欄位的 expression indexes；重複舊行情 key 依 occurrence 分辨，不能因相同時間刪除原有記錄。仍保留原 JSON 介面，讀取和回放暫不接入 SQL 查詢，因此不得宣稱已把單帳戶計算移入 SQL。

逐列對照舊／新資料，僅資料或 ordinal 有變才更新列，普通前端裁剪、末端新增不重編所有存續行。完整 fixture（12,000 行情點）證實普通修剪+新增只修改 2 筆 SQL row，而另一次只更改一兌換事件只修改 1 筆。需要掃描、驗證、序列化 incoming snapshot 才能找差異，現階段並未消除 CPU O(n)；不可把這個寫入列數當作真實磁碟 byte 數或正式延遲。

### 操作模式（維護者先在副本上驗收）

預設環境變數不變，直接啟動仍為舊 JSON。若選擇 SQLite，建議使用已更新的 Node 22.13+ 或 24（實際須能載入 `node:sqlite`；[Node 文件](https://nodejs.org/download/release/v22.13.0/docs/api/sqlite.html)），不要對正式環境直接自動遷移。

1. 主播暫停認購，停止所有舊／新版本及匯入程序，備份整份原資料目錄。確認未有 pending JSON journal；若有，依前述流程先正常啟動讓它完成復原，再停止。不要刪任何 journal。
2. **目的地必須尚不存在，且其父目錄已存在。** 將離線原資料目錄或其副本轉移到新的目的地，例如：

```sh
node stream/storage-migrate.mjs json-to-sqlite "/path/to/offline-json" "/path/to/new-sqlite"
```

新空白測試資料庫才用 `node stream/storage-migrate.mjs init-sqlite NEW_DEST`。不要用這條初始化正式既有資料。

工具核對資料格式與逐個 document 回讀等價，複製一般檔案 sidecar、舊獎勵、密鑰與既有 backup（包含合法 backup-* 子目錄，拒絕 symlink 或未知目錄）。來源市場檔與原秘密保持原樣；只暫時取得資料目錄鎖。不把 stale lock 證據或活動交易日誌帶入目的地。中途中止會留下未完成標記 `nagi-storage-migration-v1.incomplete`，整個未完成目錄不可作為正式來源；保留原件，重新選新的未存在目錄。

3. 在測試副本環境啟用。macOS/Linux：

```sh
NAGI_DATA_DIR="/path/to/new-sqlite" NAGI_STORAGE_BACKEND=sqlite npm run stream:twitch
```

Windows PowerShell：

```powershell
$env:NAGI_DATA_DIR = "C:\path\to\new-sqlite"
$env:NAGI_STORAGE_BACKEND = "sqlite"
npm run stream:twitch
```

不要和舊 JSON 資料目錄的主播程序同時連動同一頻道。SQLite 模式必須已有初始化資料庫；JSON 方式遇 SQLite 文件或 sidecar 會拒絕啟動，不默默清空名冊。未知 schema／混用活躍 JSON／不完整目錄也拒絕啟動。

4. 核對股數、待認列與取消數、FIFO、已關帳績效、各區基期、行情資料、既有個人查詢碼及同步；沒有真實生產環境驗收前，不把新 backend 當作預設正式版本。
5. **回退**不能直接改環境變數讀取此前舊 JSON（因為它已落後）。停止 SQLite 程序、備份最新 SQLite 目錄；若有原生 rollback journal 先正常啟動復原後關閉。再轉回一份全新 JSON 目錄：

```sh
node stream/storage-migrate.mjs sqlite-to-json "/path/to/current-sqlite" "/path/to/new-json"
```

設定 `NAGI_DATA_DIR` 為新 JSON 目錄，`NAGI_STORAGE_BACKEND=json` 再啟動；核對與 SQLite 最後狀態一致。保留舊 JSON、SQLite 及匯出副本。

SQLite 本機庫可能含私有名冊與 UID，和原 JSON 一樣不可放進 GitHub／公開網站／聊天。備份須在停止 writer 後整份複製，不自行刪除 `.sqlite-journal`。交易 commit 後即使未回 ACK 仍已持久化；commit 前當機會回復舊狀態。異常網路中斷丟失 Twitch 事件仍需核對。沒有實體斷電、正式長時間負載或真實 Twitch／D1 遷移測試。

### 回歸

`node stream/sqlite-storage-test.mjs`：合成 JSON → SQLite → JSON 原始欄位與順序、null/missing／重複 key、原備份/金鑰、目錄不覆寫、不完整/混用/損毀/未復原 journal 拒絕；實際程序六個中止點（begin、三 document、commit 前後），SQLite 自身原子復原；固定時間的 claims、pending、reset、stance、switch、rollover engine 回放完全一致；真實 CLI 初始化及 JSON／SQLite Twitch host 的 ticker、quotes、sync-status HTTP 回應一致，未登入 admin 均為 403。若 runtime 不含原生 SQLite，該測試明確 SKIP，JSON 基本測試仍需通過。


本機 Node 24.13.0 / SQLite 3.50.4，完整 `npm run check` 共 58 個指令通過；與 PR #1 上游基準的 2,280 次歷史定價對照全部一致。GitHub storage compatibility workflow 覆蓋 Windows/macOS/Linux × Node 22/24，以及舊 Node 22.12 JSON 宿主與交易日誌；各平台 CI 結果以實際 Actions 紀錄為準。
