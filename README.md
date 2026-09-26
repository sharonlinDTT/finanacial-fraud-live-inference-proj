# finanacial-fraud-live-inference-proj

## known issues

1. 重試計數器永遠重置為 1（jobs/inference_job.py:382 等 4 個 job 檔案）— failure_count = 1 每次例外都重設，導致「重試 3 次後跳過」的分支永遠不會觸發，一旦遇到永久性壞資料，cursor 會卡住、無限重試同一批次。
2. Job2/Job3 實際上是同步執行，不是平行（script/pipeline_runner.py:251）— rt_process/da_process 在丟進 ThreadPoolExecutor 之前就已經同步執行完 Spark 寫入了，導致 dedup 跳過機制失效，重跑時 job3 會把資料重複寫入 S3（append 模式）。

3. 正式環境 Kafka 帳密已明文提交進 git（config/app_config.yaml:10）— 且 spark_session.py 開了 io.strimzi.kafka.oauth=DEBUG log，密碼可能外洩到 driver log 裡。

4. list_batch_cycles 讀寫路徑對不上（src/progress.py:499 vs 566）— 寫入用 cycle_log/{prefix}/...，讀取卻找 {local_dir}/batch_cycles/...，導致監控功能永遠回傳空陣列。

5. checkout_progress.py 一定會 crash（:31）— cfg `["local"]["log_dirty_accounts"] `其實是字串，卻又拿字串去做 paths`["log_dirty_accounts"] `索引，會丟 TypeError。

6. apply_patterns 空 pattern 分支輸出的欄位名不一致（src/pattern_matcher.py:74 vs 104）— 空清單時輸出 matched_patterns，非空時輸出 matched_reasons，但下游只認得後者，pattern 設定檔若讀取失敗會導致 Job4 crash。

7. mark_stage_status 檔名多了一層 .json.json（僅 job1，pipeline_runner.py:219）— 與 job2/3/4 命名方式不一致。

8. 8-13：_failure_count_path/_cursor_path 重複定義、JAAS 字串未跳脫且重複三份、get_offsets_for_timestamp 的 N+1 RPC、s3_path() 脆弱的雙重查找、s3_utils.py 關閉 TLS 憑證驗證、trans_datetime 用 substring 硬切割格式脆弱。

## flow

```mermaid
flowchart TD
    K1(["Kafka: hadp-efmtransfertxn-03-mrr-s<br/>EFM 轉帳結果，JSON"])
    J1["Job 1 — raw_lander_job.py<br/>唯一直接讀 Kafka 的 job<br/>parse_and_land() → S3 Parquet：raw / dlq / kafka_monitor / parsed"]
    J2["Job 2 — real_features_job.py<br/>當日（1d）每帳戶的加密貨幣轉帳次數/金額（overwrite）"]
    J3["Job 3 — dirty_account_job.py<br/>本週期有交易、需重新算分的帳戶去重清單（append）"]
    J4["Job 4 — inference_job.py<br/>worklist + 即時(1d) + 批次(29d) 特徵<br/>+ 帳戶參考資料 join（警示分數、管制紀錄、存款類型…）"]
    P["apply_patterns() 比對 vasp_pattern_config.yaml<br/>30天內 ≥3 筆加密貨幣轉帳 或 ≥20萬元台幣<br/>＋警示分數與帳戶類型排除條件"]
    H(["命中帳戶（每批次上限 30 筆，作為安全閥）"])
    K2(["Kafka: hadp-liveinference-01-mrr-s → 核心銀行系統<br/>執行帳戶管制（存款事故即時管制）"])

    K1 --> J1
    J1 --> J2
    J1 --> J3
    J2 --> J4
    J3 --> J4
    J4 --> P
    P --> H
    H --> K2
```

1. **來源**：Kafka topic `hadp-efmtransfertxn-03-mrr-s`（EFM 轉帳結果，JSON）
2. **Job 1 — `raw_lander_job.py`**（唯一直接讀 Kafka 的 job）
   `parse_and_land()` → 寫入 S3 Parquet：`raw` / `dlq` / `kafka_monitor` / `parsed`
3. Job 1 輸出同時餵給兩支平行 job：
   - **Job 2 — `real_features_job.py`**：當日（1d）每帳戶的加密貨幣轉帳次數/金額（`overwrite`）
   - **Job 3 — `dirty_account_job.py`**：本週期有交易、需重新算分的帳戶去重清單（`append`）
4. **Job 4 — `inference_job.py`**：合併 worklist + 即時（1d）+ 批次（29d）特徵，並 join 帳戶參考資料（警示分數、管制紀錄、存款類型…）
5. **`apply_patterns()`** 比對 `vasp_pattern_config.yaml`：30 天內 ≥3 筆加密貨幣轉帳，或 ≥20 萬元台幣，並附加警示分數與帳戶類型排除條件
6. **命中帳戶**（每批次上限 30 筆，作為安全閥）→ 送往 Kafka topic `hadp-liveinference-01-mrr-s` → 核心銀行系統，執行帳戶管制（存款事故即時管制）

## 目錄結構

- `config/app_config.yaml` — Kafka topics/帳密、S3 buckets/路徑、Spark 調校參數。Kafka 密碼以明文提交進 git。
- `config/vasp_pattern_config.yaml` — 詐欺「規則」定義（取代了模型的角色）
- `src/` — 共用函式庫：設定載入、Kafka 讀寫、offset/cursor 追蹤、schema 定義、S3 工具、Spark session 建置、前處理、規則比對引擎
- `feature/` — VASP/加密貨幣轉帳特徵計算、帳戶屬性查詢
- `jobs/` — 四支正式環境的 streaming job（見下）
- `script/pipeline_runner.py` — 實際的協調器（以 5 分鐘為週期批次跑完 4 支 job，而非各自獨立的 streaming query）