"""
Job 1 — 原始資料落地任務
========================================
觸發頻率       : 每 5 分鐘執行一次
主要職責       :
    解析 Kafka data，寫入 S3
        - raw/(原始資料)
        - parsed/(解析資料)
        - DLQ(錯誤資料)
        - kafka_monitor(監控資訊)

    本 Job 是唯一直接消費 Kafka 的任務

    Commit 定義：
        當資料成功寫入 S3(partition: as_of_date)視為 commit 成功

整體流程:
    Job 2(realtime_features_job)與 Job 3(dirty_account_job)
    皆從 parsed/ 讀取資料

    兩個 Job:
        - 各自擁有獨立的 checkpoint
        - 彼此互不影響
        - 在本 Job 寫入新檔後並行執行處理
"""

import logging
import sys
from pathlib import Path

from pyspark.sql import DataFrame

sys.path.insert(0, str(Path(__file__).parent.parent))

from src.config import load_config, s3_path, now_tw
from src.raw_lander import parse_and_land
from src.spark_session import await_termination_with_retries, create_spark_from_config
from src.kafka_reader import read_kafka_df
from src.schemas import EFM_RESULT_SCHEMA

logger = logging.getLogger(__name__)


def make_process_batch(
    topic,
    schema,
    raw_kafka_path: str,
    parsed_path: str,
    dlq_path: str,
    kafka_monitor_path: str,
    run_date=None,
):
    """
    parameters
    
    topic
    schema
    raw_kafka_path: raw data 儲存路徑
    parsed_path: parsed 成功儲存路徑
    dlq_path: parsed 失敗儲存路徑
    kafka_monitor_path: kafka 監控數據儲存路徑
    run_date: 可指定as_of_date partitions(yyyy-mm-dd)
    """

    def process_batch(raw_df: DataFrame, epoch_id: int):
        """
        回傳值："completed" | "skipped" | "empty"

        Structured Streaming 的 foreachBatch 不理會回傳值，不影響原本 streaming 用法
        pipeline_runner.py 需靠回傳值判斷 job1 這一輪是否真的落地成功:
            若因逾時或例外被跳過，不能讓 cursor 前進，否則這個 offset 區間的資料就永遠遺失
        若失敗重試兩次，就直接讓 cursor 前進
        """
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
            failure_count = 1
            max_batch_retries = 3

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


def main():
    cfg = load_config()
    spark = create_spark_from_config("RawLanderJob", cfg)

    kafka_cfg = cfg["kafka"]
    paths = cfg["s3"]["paths"]
    topic_efm_result = kafka_cfg["topic_efm_result"]

    raw_stream = read_kafka_df(
        spark, topic_efm_result, kafka_cfg, stream=True, starting_offsets="latest"
    )

    query = (
        raw_stream.writeStream.outputMode("append")
        .foreachBatch(
            make_process_batch(
                topic_efm_result,
                EFM_RESULT_SCHEMA,
                s3_path(cfg, paths["kafka_raw_efm_result"]),
                s3_path(cfg, paths["kafka_parsed_efm_result"]),
                s3_path(cfg, paths["kafka_dlq_efm_result"]),
                s3_path(cfg, paths["kafka_monitor_efm_result"]),
            )
        )
        .option(
            "checkpointLocation",
            s3_path(cfg, paths["checkpoints"]["checkpoints_kafka_raw_efm_result"]),
        )
        .trigger(processingTime=cfg["spark"]["trigger_interval"])
        .start()
    )

    await_termination_with_retries(query, "RawLanderJob")


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    main()
