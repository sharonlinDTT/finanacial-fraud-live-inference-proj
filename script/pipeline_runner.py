"""
batch 執行 pipeline（Job1 -> Job2/Job3 -> Job4）
"""

import argparse
import contextlib
import json
import logging
import sys
import time
from pyspark.sql import DataFrame
from concurrent.futures import ThreadPoolExecutor, wait
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo
from pathlib import Path

from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).parent.parent))

from jobs.dirty_account_job import (
    make_process_batch as make_dirty_account_process,
)
from jobs.inference_job import (
    make_process_batch as make_inference_process,
)
from src.raw_lander import parse_and_land
from jobs.real_features_job import make_process_batch as make_rt_features_process
from src.config import get_max_records_per_cycle, load_config, s3_path, now_tw
from src.kafka_offsets import (
    cap_ending_offsets,
    get_latest_offsets,
    get_offsets_for_timestamp,
    offsets_to_spark_json,
)
from src.kafka_reader import read_kafka_by_offset
from src.progress import (
    mark_batch_cycle_completed,
    mark_batch_cycle_failed,
    mark_batch_cycle_started,
    mark_stage_status,
    read_kafka_cursor,
    write_kafka_cursor,
)
from feature.acct_feature import get_industry_code
from src.spark_session import create_spark_from_config
from src.schemas import EFM_RESULT_SCHEMA, DIRTY_ACCOUNTS_SCHEMA

logger = logging.getLogger(__name__)


@contextlib.contextmanager
def _timed(label: str, epoch_id: int):
    """Log execution time for each job step."""
    t0 = time.time()
    logger.info("epoch %d  [%s] started", epoch_id, label)
    try:
        yield
    finally:
        logger.info(
            "epoch %d  [%s] finished — %.2fs", epoch_id, label, time.time() - t0
        )


def resolve_starting_offsets(
    spark, cfg: dict, args: argparse.Namespace
) -> dict[int, int]:
    """
    決定這次啟動要從哪個 Kafka offset 開始，優先順序：
      1. --start-offsets（人工指定明確 offset，忽略 cursor）
      2. --start-time   （人工指定時間點，換算成 offset，忽略 cursor）
      3. --reset-cursor 沒有設定時，讀本地持久化 cursor（正常 crash 重啟走這條）
      4. 以上都沒有（第一次啟動、且沒有指定 --reset-cursor 以外的參數）
         → 走 config 的 kafka.default_start_offset
    """
    kafka_cfg = cfg["kafka"]
    topic = kafka_cfg["topic_efm_result"]
    local_cursor_dir = cfg["local"]["kafka_cursor"]

    if args.start_offsets:
        try:
            raw = json.loads(args.start_offsets)
            offsets = {int(p): int(off) for p, off in raw.items()}
        except (json.JSONDecodeError, ValueError, AttributeError) as e:
            raise ValueError(
                f'--start-offsets 必須是 JSON 物件，如 \'{{"0":100,"1":200}}\'：{e}'
            ) from e
        logger.warning(
            "手動指定 --start-offsets=%s，忽略既有 cursor（用於補跑/回放）",
            offsets,
        )
        return offsets

    if args.start_time:
        dt = datetime.fromisoformat(args.start_time).replace(
            tzinfo=ZoneInfo("Asia/Taipei")
        )
        ts_ms = int(dt.timestamp() * 1000)
        offsets = get_offsets_for_timestamp(spark, cfg, topic, ts_ms)
        logger.warning(
            "手動指定 --start-time=%s -> offsets=%s，忽略既有 cursor（用於補跑/回放）",
            args.start_time,
            offsets,
        )
        return offsets

    if not args.reset_cursor:
        cursor = read_kafka_cursor(local_cursor_dir, topic)
        if cursor is not None:
            logger.info("從既有 cursor 接續：%s", cursor)
            return cursor
        logger.info("找不到既有 cursor，改用 config 預設值")
    else:
        logger.warning("--reset-cursor 已設定，略過既有 cursor，改用 config 預設值")

    default_mode = kafka_cfg.get("default_start_offset", "latest")
    latest_offsets = get_latest_offsets(spark, cfg, topic)
    if default_mode == "earliest":
        offsets = {p: 0 for p in latest_offsets}
    else:
        offsets = dict(latest_offsets)
    logger.warning(
        "第一次啟動，採用 kafka.default_start_offset=%s：%s", default_mode, offsets
    )
    return offsets


def _make_job1_process(
    cfg: dict,
    topic,
    schema,
    raw_kafka_path: str,
    parsed_path: str,
    dlq_path: str,
    kafka_monitor_path: str,
    run_date=None,
):
    max_batch_retries = cfg["spark"]["max_batch_retries"]
    failure_count = 1

    def process_batch(raw_df: DataFrame, epoch_id: int):
        nonlocal failure_count

        if raw_df.rdd.isEmpty():
            return "empty"

        today = run_date or now_tw().strftime("%Y-%m-%d")

        try:
            parse_and_land(
                raw_df,
                topic=topic,
                schema=schema,
                epoch_id=epoch_id,
                raw_kafka_path=raw_kafka_path,
                parsed_path=parsed_path,
                dlq_path=dlq_path,
                kafka_monitor_path=kafka_monitor_path,
                today=today,
            )
            logger.info("epoch %d: raw landing done for as_of_date=%s", epoch_id, today)
            return "completed"

        except Exception as exc:
            if failure_count < max_batch_retries:
                logger.error(
                    "epoch %d: unhandled exception (attempt %d/%d) — re-raising so "
                    "Spark does NOT advance the checkpoint and retries this batch: %s",
                    epoch_id,
                    failure_count,
                    max_batch_retries,
                    exc,
                    exc_info=True,
                )
                failure_count += 1
                raise

            logger.error(
                "epoch %d: unhandled exception — exceeded %d retries, permanently "
                "skipping this batch (DATA LOSS: this Kafka offset range will not be "
                "reprocessed — manual investigation required): %s",
                epoch_id,
                max_batch_retries,
                exc,
                exc_info=True,
            )
            return "skipped"

    return process_batch


def run_cycle(
    spark,
    cfg: dict,
    epoch_id: int,
    starting_offsets: dict[int, int],
    pattern_config_holder: dict,
    dedup_holder: dict,
    industry_code_holder: DataFrame,
    today: str,
) -> dict[int, int]:
    """
    執行一輪完整的 pipeline（Job1 -> Job2/Job3 -> Job4）
    """
    paths = cfg["s3"]["paths"]
    kafka_cfg = cfg["kafka"]
    topic = kafka_cfg["topic_efm_result"]
    local_stage_dir = cfg["local"]["pipeline_stage"]
    max_collect = cfg["s3"]["executor"]["max_collect"]

    raw_kafka_path = s3_path(cfg, paths["kafka_raw_efm_result"])
    parsed_path = s3_path(cfg, paths["kafka_parsed_efm_result"])
    dlq_path = s3_path(cfg, paths["kafka_dlq_efm_result"])
    kafka_monitor_path = s3_path(cfg, paths["kafka_monitor_efm_result"])

    max_records = get_max_records_per_cycle(cfg)

    # Dedup key：同一組 starting_offsets 代表是整輪失敗後、cursor沒前進的重跑
    # 只要 starting_offsets 換了，就重設兩個 job 的完成旗標
    cycle_key = tuple(sorted(starting_offsets.items()))
    if dedup_holder.get("starting_key") != cycle_key:
        dedup_holder["starting_key"] = cycle_key
        dedup_holder["job2_done"] = False
        dedup_holder["job3_done"] = False

    # 決定這輪的 offset 範圍：latest 查詢，超過 max_records_per_cycle 會裁切，保留到下一輪
    with _timed("resolve_offset_range", epoch_id):
        latest_offsets = get_latest_offsets(spark, cfg, topic)
        ending_offsets, backlog = cap_ending_offsets(
            starting_offsets, latest_offsets, max_records
        )
        if backlog > 0:
            logger.warning(
                "epoch %d: 本輪超過 max_records_per_cycle，裁切後仍有 %d 筆留給下一輪",
                epoch_id,
                backlog,
            )

    total_available = sum(
        max(0, ending_offsets[p] - starting_offsets.get(p, ending_offsets[p]))
        for p in ending_offsets
    )
    if total_available == 0:
        logger.info("epoch %d: 沒有新訊息（offset 沒有前進）", epoch_id)
        return ending_offsets

    effective_starting = {
        p: starting_offsets.get(p, ending_offsets[p]) for p in ending_offsets
    }
    starting_json = offsets_to_spark_json(topic, effective_starting)
    ending_json = offsets_to_spark_json(topic, ending_offsets)

    # Job 1: Kafka 依 offset 區間讀取
    with _timed("kafka_read", epoch_id):
        raw_df = read_kafka_by_offset(spark, cfg, topic, starting_json, ending_json)

    if raw_df.rdd.isEmpty():
        logger.info(
            "epoch %d: offset 區間 %s -> %s 內沒有訊息",
            epoch_id,
            starting_json,
            ending_json,
        )
        return ending_offsets

    t_job1_start = time.time()
    try:
        with _timed("job1_raw_lander", epoch_id):
            job1_status = _make_job1_process(
                cfg,
                topic,
                EFM_RESULT_SCHEMA,
                raw_kafka_path,
                parsed_path,
                dlq_path,
                kafka_monitor_path,
                run_date=today,
            )(raw_df, epoch_id)
        t_job1_end = time.time()
        mark_stage_status(
            local_stage_dir,
            today,
            epoch_id,
            "job1_raw_lander.json",
            job1_status or "failed",
        )
    except Exception:
        mark_stage_status(
            local_stage_dir, today, epoch_id, "job1_raw_lander.json", "failed"
        )
        raise

    if job1_status not in ("completed", "empty"):
        raise RuntimeError(
            f"epoch {epoch_id}: job1 未成功落地（status={job1_status}）"
            f" — 本輪不前進 cursor，下輪會重讀同一段 offset"
        )

    # 讀回 Job 1 剛寫的 parquet
    # as_of_date 依 DATATIME（UTC）切分，台灣時間 00:00–08:00 的交易會落在前一天的 partition，
    # 因此讀昨天 + 今天兩個 partition（partition 不存在不會報錯）
    yesterday = (
        datetime.strptime(today, "%Y-%m-%d") - timedelta(days=1)
    ).strftime("%Y-%m-%d")
    with _timed("s3_read_back", epoch_id):
        try:
            txn_df = (
                spark.read.parquet(s3_path(cfg, paths["kafka_parsed_efm_result"]))
                .filter(F.col("as_of_date").isin(yesterday, today))
                .cache()
            )
        except Exception:
            logger.error(
                "epoch %d: 讀回 kafka_parsed_efm_result 失敗 — 本輪不前進 cursor",
                epoch_id,
                exc_info=True,
            )
            raise

    if txn_df.rdd.isEmpty():
        logger.warning(
            "epoch %d: kafka_parsed_efm_result 在時間區間 [%.3f, %.3f] 內沒有資料",
            epoch_id,
            t_job1_start,
            t_job1_end,
        )
        txn_df.unpersist()
        return ending_offsets

    # Job 2 + 3: 各自建 process function，thread 並行
    job_status = {"job2": None, "job3": None}

    def _run_job2():
        if dedup_holder.get("job2_done"):
            logger.info("epoch %d: job2 這組 offset 先前已成功，跳過重跑", epoch_id)
            job_status["job2"] = "completed"
            mark_stage_status(
                local_stage_dir, today, epoch_id, "job2_realtime_features", "completed"
            )
            return
        try:
            with _timed("job2_realtime_features", epoch_id):
                status = make_rt_features_process(spark, cfg, run_date=today)(
                    txn_df, epoch_id
                )
            job_status["job2"] = status
            if status == "completed":
                dedup_holder["job2_done"] = True
            mark_stage_status(
                local_stage_dir, today, epoch_id, "job2_realtime_features", status
            )
        except Exception:
            mark_stage_status(
                local_stage_dir, today, epoch_id, "job2_realtime_features", "failed"
            )
            raise

    def _run_job3():
        if dedup_holder.get("job3_done"):
            logger.info("epoch %d: job3 這組 offset 先前已成功，跳過重跑", epoch_id)
            job_status["job3"] = "completed"
            mark_stage_status(
                local_stage_dir, today, epoch_id, "job3_dirty_account", "completed"
            )
            return
        try:
            with _timed("job3_dirty_account", epoch_id):
                txn_df_target = txn_df.filter(F.col("epoch_id") == epoch_id)
                status = make_dirty_account_process(spark, cfg, run_date=today)(
                    txn_df_target, epoch_id
                )
            job_status["job3"] = status
            if status == "completed":
                dedup_holder["job3_done"] = True
            mark_stage_status(
                local_stage_dir, today, epoch_id, "job3_dirty_account", status
            )
        except Exception:
            mark_stage_status(
                local_stage_dir, today, epoch_id, "job3_dirty_account", "failed"
            )
            raise

    with ThreadPoolExecutor(max_workers=max_collect) as pool:
        f2 = pool.submit(_run_job2)
        f3 = pool.submit(_run_job3)
        done, _ = wait([f2, f3])

    txn_df.unpersist()

    for f in done:
        f.result()

    if job_status["job2"] != "completed" or job_status["job3"] != "completed":
        raise RuntimeError(
            f"epoch {epoch_id}: job2/job3 未完整成功"
            f"（job2={job_status['job2']}, job3={job_status['job3']}）"
            f" — 跳過 job4，本輪不前進 cursor"
        )

    # Job 4
    with _timed("job4_read_dirty_accounts", epoch_id):
        try:
            dirty_accounts_df = (
                spark.read.parquet(s3_path(cfg, paths["dirty_accounts"])).filter(
                    F.col("epoch_id") == F.lit(epoch_id).cast("long")
                )
            ).cache()

        except Exception:
            dirty_accounts_df = spark.createDataFrame([], DIRTY_ACCOUNTS_SCHEMA)

    with _timed("job4_inference", epoch_id):
        job_status = make_inference_process(
            spark, cfg, pattern_config_holder, industry_code_holder, run_date=today
        )(dirty_accounts_df, epoch_id)
    mark_stage_status(local_stage_dir, today, epoch_id, "job4_inference", "completed")

    return ending_offsets


def main(run_date=None):
    parser = argparse.ArgumentParser(description="Pipeline Runner")
    parser.add_argument(
        "--start-time",
        default=None,
        help="人工指定起始時間點（ISO 格式，如 2026-07-05T09:00:00+00:00），"
        "會換算成該時間點的 Kafka offset，並忽略既有 cursor。用於補跑/回放",
    )
    parser.add_argument(
        "--start-offsets",
        default=None,
        help='人工指定起始 offset，JSON 格式，如 \'{"0":100,"1":200}\'，'
        "會忽略既有 cursor，優先權高於 --start-time。用於精確回放",
    )
    parser.add_argument(
        "--reset-cursor",
        action="store_true",
        help="忽略 cursor，改用 config 的 kafka.default_start_offset 重新起算",
    )
    args = parser.parse_args()

    cfg = load_config()
    spark = create_spark_from_config("PipelineRunner", cfg)
    cycle_second = cfg["spark"]["cycle_second"]
    local_cursor_dir = cfg["local"]["kafka_cursor"]
    topic = cfg["kafka"]["topic_efm_result"]
    local_stage_dir = cfg["local"]["pipeline_stage"]

    starting_offsets = resolve_starting_offsets(spark, cfg, args)

    pattern_config_holder: dict = {"config": None}

    dedup_holder: dict = {"starting_key": None, "job2_done": False, "job3_done": False}

    industry_code_holder = get_industry_code(spark).cache()

    while True:
        now_ms = int(now_tw().timestamp() * 1000)
        epoch_id = now_ms // (cycle_second * 1000)
        today = run_date or now_tw().strftime("%Y-%m-%d")

        mark_batch_cycle_started(local_stage_dir, epoch_id, now_ms, now_ms, today)

        cycle_start = time.time()
        try:
            ending_offsets = run_cycle(
                spark,
                cfg,
                epoch_id,
                starting_offsets,
                pattern_config_holder,
                dedup_holder,
                industry_code_holder,
                today,
            )
            # cursor 只有在整輪成功後才前進
            write_kafka_cursor(local_cursor_dir, topic, ending_offsets)
            logger.info(f"starting offset:{starting_offsets}")
            logger.info(f"ending offset:{ending_offsets}")
            starting_offsets = ending_offsets

            mark_batch_cycle_completed(
                local_stage_dir,
                epoch_id,
                now_ms,
                int(now_tw().timestamp() * 1000),
                today,
            )
        except Exception as e:
            mark_batch_cycle_failed(
                local_stage_dir,
                epoch_id,
                now_ms,
                int(now_tw().timestamp() * 1000),
                today,
                str(e),
            )
            logger.error("cycle epoch=%d failed: %s", epoch_id, e, exc_info=True)
            # cursor 沒有前進：下一輪會用同一組 starting_offsets 重跑整輪

        cycle_elapsed = time.time() - cycle_start
        sleep_sec = max(0, cycle_second - cycle_elapsed)
        logger.info(
            "epoch %d cycle total=%.2fs — sleeping %.1fs until next cycle",
            epoch_id,
            cycle_elapsed,
            sleep_sec,
        )
        time.sleep(sleep_sec)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    main()
