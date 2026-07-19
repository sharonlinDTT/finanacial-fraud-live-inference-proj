"""
每個 epoch 的進度標記

資料結構
------
log_dirty_accounts/
  as_of_date={YYYY-MM-DD}/
    epoch={epoch_id:010d}/
      _started.json     -- 在 foreachBatch 一開始寫入
      _completed.json   -- 在 Kafka 傳送成功後寫入

pipeline_stage/
  as_of_date={YYYY-MM-DD}/
    epoch={epoch_id:010d}/
        job1_raw_lander.json
        job2_realtime_features.json
        job3_dirty_account.json
        job4_inference.json
"""

import json
import logging
import os
import re
import tempfile
from datetime import datetime
from pathlib import Path
from typing import Any, List
from src.config import now_tw

logger = logging.getLogger(__name__)


def _now() -> str:
    return now_tw().isoformat()


def _write_json(path: Path, payload: dict) -> None:
    # 確保目標目錄存在，若不存在則遞迴建立
    path.parent.mkdir(parents=True, exist_ok=True)

    # 建立暫存檔，避免直接覆寫造成資料損毀
    with tempfile.NamedTemporaryFile(
        mode="w",
        encoding="utf-8",
        delete=False,
        dir=path.parent,
    ) as tmp:
        json.dump(payload, tmp, ensure_ascii=False)
        temp_name = tmp.name

    # 原子性替換
    os.replace(temp_name, path)


def _date_dir(
    local_dir: str,
    prefix: str,
    date: str,
) -> Path:
    return Path(local_dir) / prefix / f"as_of_date={date}"


def _epoch_dir(
    local_dir: str,
    prefix: str,
    date: str,
    epoch_id: int,
) -> Path:
    return _date_dir(local_dir, prefix, date) / f"epoch={epoch_id:010d}"


def _batch_cycle_dir(
    local_dir: str,
    prefix: str,
    date: str,
    epoch_id: int,
) -> Path:
    return _date_dir(local_dir, prefix, date) / f"cycle_{epoch_id:010d}.json"


def _stage_status_path(
    prefix: str,
    as_of_date: str,
    epoch_id: int,
    stage_name: str,
) -> Path:
    return (
        _epoch_dir(
            local_dir="log",
            prefix=prefix,
            date=as_of_date,
            epoch_id=epoch_id,
        )
        / f"{stage_name}.json"
    )


def _failure_count_path(
    local_dir: str,
    job_name: str,
    date: str,
    epoch_id: int,
) -> Path:
    return (
        _epoch_dir(
            local_dir=local_dir,
            prefix="batch_failures",
            date=date,
            epoch_id=epoch_id,
        )
        / f"{job_name}.json"
    )


def _skip_record_path(
    local_dir: str,
    date: str,
    job_name: str,
    epoch_id: int,
) -> Path:
    return (
        Path(local_dir)
        / "skipped"
        / f"as_of_date={date}"
        / f"{job_name}_epoch={epoch_id:010d}.json"
    )


def _cursor_path(local_dir: str, topic: str) -> Path:
    safe_topic = topic.replace("/", "_")
    return Path(local_dir) / "kafka_cursor" / f"{safe_topic}.json"


def _write_marker(
    prefix: str,
    as_of_date: str,
    epoch_id: int,
    filename: str,
    payload: dict[str, Any],
    log_msg: str,
) -> None:
    path = (
        _epoch_dir(
            local_dir="log",
            prefix=prefix,
            date=as_of_date,
            epoch_id=epoch_id,
        )
        / filename
    )

    try:
        _write_json(path, payload)
        logger.debug(log_msg, epoch_id)
    except Exception as e:
        logger.warning("Could not write marker (%s): %s", filename, e)


# Raw Lander Job(尚未套用)
def mark_raw_lander_completed(
    prefix: str,
    as_of_date: str,
    epoch_id: int,
    row_count: int,
) -> None:
    """Write _completed.json after raw landing succeeds (or the batch was empty)."""
    payload = {
        "epoch_id": epoch_id,
        "as_of_date": as_of_date,
        "row_count": row_count,
        "processed_datetime": _now(),
    }
    try:
        _write_marker(
            prefix=prefix,
            as_of_date=as_of_date,
            epoch_id=epoch_id,
            filename="_completed.json",
            payload=payload,
            log_msg="raw_lander progress marked completed: epoch=%d",
        )

        logger.debug("raw_lander progress marked completed: epoch=%d", epoch_id)
    except OSError as e:
        logger.warning("Could not write raw_lander progress marker: %s", e)


# Realtime Features Job(尚未套用)
def mark_realtime_completed(
    prefix: str,
    as_of_date: str,
    epoch_id: int,
    users_updated: int,
) -> None:
    """Write _completed.json after realtime_features write succeeds."""

    payload = {
        "epoch_id": epoch_id,
        "as_of_date": as_of_date,
        "users_updated": users_updated,
        "processed_datetime": _now(),
    }

    _write_marker(
        prefix=prefix,
        as_of_date=as_of_date,
        epoch_id=epoch_id,
        filename="_completed.json",
        payload=payload,
        log_msg="realtime progress marked completed: epoch=%d",
    )


# Inference Job
def mark_inference_started(
    prefix: str,
    as_of_date: str,
    epoch_id: int,
    batch_count: int,
    source_files: list[str],
) -> None:
    # 記錄本次 inference 開始執行的資訊(dirty_account_job.py)
    payload = {
        "epoch_id": epoch_id,
        "as_of_date": as_of_date,
        "batch_count": batch_count,
        # 僅保留前 20 個來源檔案名稱作為追蹤用途
        "source_files": source_files[:20],
        "processed_datetime": _now(),
    }

    _write_marker(
        prefix,
        as_of_date,
        epoch_id,
        "_started.json",
        payload,
        "inference started: epoch=%d",
    )


def mark_inference_completed(
    prefix: str,
    as_of_date: str,
    epoch_id: int,
    batch_count: int,
    matched_count: int,
) -> None:
    # 記錄本次 inference 完成後的統計資訊(inference_job.py)
    payload = {
        "epoch_id": epoch_id,
        "as_of_date": as_of_date,
        "batch_count": batch_count,
        "matched_count": matched_count,
        "processed_datetime": _now(),
    }

    _write_marker(
        prefix,
        as_of_date,
        epoch_id,
        "_completed.json",
        payload,
        "inference completed: epoch=%d",
    )


# Per-epoch failure counter(尚未套用)
def _failure_count_path(
    local_dir: str, job_name: str, date: str, epoch_id: int
) -> Path:
    return _epoch_dir(local_dir, "batch_failures", date, epoch_id) / f"{job_name}.json"


def record_batch_failure(
    local_dir: str,
    job_name: str,
    as_of_date: str,
    epoch_id: int,
    reason: str,
) -> int:
    """
    記錄某個 job 在某個 epoch 又失敗一次，回傳目前累積失敗次數
    """
    path = _failure_count_path(
        local_dir,
        job_name,
        as_of_date,
        epoch_id,
    )

    count = 1

    if path.exists():
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
            count = int(data.get("count", 0)) + 1
        except (
            OSError,
            json.JSONDecodeError,
            ValueError,
            TypeError,
        ):
            count = 1

    payload = {
        "job": job_name,
        "epoch_id": epoch_id,
        "as_of_date": as_of_date,
        "count": count,
        "last_reason": reason,
        "processed_datetime": _now(),
    }

    try:
        _write_json(path, payload)
    except OSError as e:
        logger.warning(
            "Could not write batch failure counter for %s epoch=%d: %s",
            job_name,
            epoch_id,
            e,
        )

    return count


# Skip records
def mark_epoch_skipped(
    local_dir: str,
    job_name: str,
    date: str,
    epoch_id: int,
    account_nbrs: list[str],
    reason: str,
) -> None:
    """
    Write a skip record when an epoch is abandoned (timeout or unhandled error).

    Path: {local_dir}/skipped/date={date}/{job_name}_epoch={epoch_id:010d}.json
    """
    path = _skip_record_path(
        local_dir,
        date,
        job_name,
        epoch_id,
    )

    payload = {
        "job": job_name,
        "epoch_id": epoch_id,
        "as_of_date": date,
        "reason": reason,
        "account_nbrs": account_nbrs[:10_000],
        "skipped_at": _now(),
    }

    try:
        _write_json(path, payload)

        logger.warning(
            "epoch %d skipped [%s]: %s accounts=%d",
            epoch_id,
            job_name,
            reason,
            len(account_nbrs),
        )
    except OSError as e:
        logger.error(
            "Could not write skip marker for epoch %d: %s",
            epoch_id,
            e,
        )


# pipeline_runner: Kafka Offset Cursor
def _cursor_path(local_dir: str, topic: str) -> Path:
    safe_topic = topic.replace("/", "_")
    return Path(local_dir) / "kafka_cursor" / f"{safe_topic}.json"


def read_kafka_cursor(local_dir: str, topic: str) -> dict[int, int] | None:
    """
    讀取上次成功處理完畢後持久化的 Kafka offset cursor

    回傳 {partition: next_start_offset}；若檔案不存在（第一次啟動）或讀取/
    解析失敗，回傳 None
    """
    path = _cursor_path(local_dir, topic)
    if not path.exists():
        return None
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        return {int(p): int(off) for p, off in data.get("offsets", {}).items()}
    except (OSError, json.JSONDecodeError, ValueError, AttributeError) as e:
        logger.error(
            "Could not read kafka cursor at %s: %s — treating as no cursor", path, e
        )
        return None


def write_kafka_cursor(local_dir: str, topic: str, offsets: dict[int, int]) -> None:
    """
    持久化這輪處理完後的 Kafka offset cursor
    """
    path = _cursor_path(local_dir, topic)
    path.parent.mkdir(parents=True, exist_ok=True)
    payload = {
        "topic": topic,
        "offsets": {str(p): off for p, off in offsets.items()},
        "updated_datetime": _now(),
    }
    tmp_path = path.parent / f"{path.name}.tmp"
    try:
        tmp_path.write_text(json.dumps(payload), encoding="utf-8")
        os.replace(tmp_path, path)
        logger.info("kafka cursor advanced: topic=%s offsets=%s", topic, offsets)
    except OSError as e:
        logger.error("Could not write kafka cursor for topic=%s: %s", topic, e)
        raise  # cursor 沒寫成功絕對不能被當成「已前進」，往上拋讓這輪視為失敗


# pipeline_runner: Stage-level status
def mark_stage_status(
    prefix: str,
    as_of_date: str,
    epoch_id: int,
    stage_name: str,
    status: str,
    log_msg: str = "stage_progress",
) -> None:
    """
    記錄 pipeline_runner 每個 stage 在這個 epoch 的實際結果

    status 值："completed" | "skipped" | "empty" | "failed"
    """
    payload = {
        "stage": stage_name,
        "epoch_id": epoch_id,
        "as_of_date": as_of_date,
        "status": status,
        "processed_datetime": _now(),
    }
    try:
        _write_marker(
            prefix=prefix,
            as_of_date=as_of_date,
            epoch_id=epoch_id,
            filename=f"{stage_name}.json",
            payload=payload,
            log_msg=log_msg,
        )
        logger.info(
            "stage status recorded: epoch=%d stage=%s status=%s",
            epoch_id,
            stage_name,
            status,
        )
    except OSError as e:
        logger.warning("Could not write stage status marker (%s): %s", stage_name, e)


def read_stage_status(
    prefix: str,
    as_of_date: str,
    epoch_id: int,
    stage_name: str,
) -> str | None:
    """讀取某個 epoch 的某個 stage 狀態；供人工查詢 check_progress.py 使用"""

    path = _stage_status_path(
        prefix,
        as_of_date,
        epoch_id,
        stage_name,
    )

    if not path.exists():
        return None
    try:
        return json.loads(path.read_text(encoding="utf-8")).get("status")
    except (OSError, json.JSONDecodeError) as e:
        logger.warning("Could not read stage status (%s): %s", stage_name, e)
        return None


# Batch Pipeline Runner cycle tracking
def _write_batch_cycle(
    prefix: str,
    epoch_id: int,
    start_ms: int,
    end_ms: int,
    as_of_date: str,
    status: str,
    reason: str = "",
) -> None:

    path = _batch_cycle_dir(
        local_dir="cycle_log", prefix=prefix, date=as_of_date, epoch_id=epoch_id
    )

    payload: dict[str, Any] = {
        "epoch_id": epoch_id,
        "start_ms": start_ms,
        "end_ms": end_ms,
        "start_ts": datetime.fromtimestamp(start_ms / 1000).isoformat(),
        "end_ts": datetime.fromtimestamp(end_ms / 1000).isoformat(),
        "status": status,
        "updated_at": _now(),
    }
    if reason:
        payload["reason"] = reason
    try:
        _write_json(path, payload)
    except OSError as e:
        logger.warning("Could not write batch cycle record epoch=%d: %s", epoch_id, e)


def mark_batch_cycle_started(
    local_dir: str,
    epoch_id: int,
    start_ms: int,
    end_ms: int,
    as_of_date: str,
) -> None:
    """Write cycle record with status=started at the top of each pipeline_runner cycle."""
    _write_batch_cycle(local_dir, epoch_id, start_ms, end_ms, as_of_date, "started")
    logger.debug("batch cycle started: epoch=%d  [%d, %d)", epoch_id, start_ms, end_ms)


def mark_batch_cycle_completed(
    local_dir: str,
    epoch_id: int,
    start_ms: int,
    end_ms: int,
    as_of_date: str,
) -> None:
    _write_batch_cycle(local_dir, epoch_id, start_ms, end_ms, as_of_date, "completed")
    logger.debug("batch cycle completed: epoch=%d", epoch_id)


def mark_batch_cycle_failed(
    local_dir: str,
    epoch_id: int,
    start_ms: int,
    end_ms: int,
    as_of_date: str,
    reason: str,
) -> None:
    _write_batch_cycle(
        local_dir, epoch_id, start_ms, end_ms, as_of_date, "failed", reason
    )
    logger.warning("batch cycle failed: epoch=%d  reason=%s", epoch_id, reason)


def list_batch_cycles(local_dir: str, as_of_date: str) -> list[dict]:
    """
    Return all batch cycle records for a given date, sorted by epoch_id.

    status values:
      started   — cycle is currently running (or process crashed mid-cycle)
      completed — all 4 jobs finished successfully
      failed    — at least one job raised an unhandled exception
    """
    base = Path(local_dir) / "batch_cycles" / f"as_of_date={as_of_date}"
    if not base.exists():
        return []

    records = []
    for path in sorted(base.iterdir()):
        if path.suffix != ".json":
            continue
        try:
            records.append(json.loads(path.read_text(encoding="utf-8")))
        except (OSError, json.JSONDecodeError) as e:
            logger.warning("Could not read batch cycle record %s: %s", path, e)

    return records


# Query helpers
def list_incomplete_inference_epochs(
    prefix: str,
    as_of_date: str,
) -> List[int]:
    """
    回傳在 local 有 _started.json 但沒有 _completed.json 的 epoch_id 清單

    檔案路徑格式：
    log/{prefix}/as_of_date={as_of_date}/epoch=XXXXXXXXXX/
    """
    base_dir = _date_dir(
        local_dir="log",
        prefix=prefix,
        date=as_of_date,
    )

    started: set[int] = set()
    completed: set[int] = set()

    for root, _, files in os.walk(base_dir):
        m = re.search(r"epoch=(\d+)", str(root))
        if not m:
            continue

        epoch_id = int(m.group(1))

        if "_started.json" in files:
            started.add(epoch_id)

        if "_completed.json" in files:
            completed.add(epoch_id)

    return sorted(started - completed)


def list_skipped_epochs(
    local_dir: str,
    as_of_date: str,
    job_name: str | None = None,
) -> list[dict]:
    """
    Return all skip records for a given date, optionally filtered by job_name.
    """
    skip_dir = Path(local_dir) / "skipped" / f"as_of_date={as_of_date}"
    if not skip_dir.exists():
        return []

    records = []
    for path in sorted(skip_dir.iterdir()):
        if not path.suffix == ".json":
            continue
        if job_name and not path.name.startswith(f"{job_name}_"):
            continue
        try:
            records.append(json.loads(path.read_text(encoding="utf-8")))
        except (OSError, json.JSONDecodeError) as e:
            logger.warning("Could not read skip record %s: %s", path, e)

    return records
