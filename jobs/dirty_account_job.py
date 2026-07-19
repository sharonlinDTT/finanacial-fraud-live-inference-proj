"""
Job 3 — Dirty Account Job
記錄待更新帳號清單

Source   : s3://coe-temp-ml/coe_temp_ml.db/kafka_parsed_efmtransfertxn_03  (written by Job 1)
Parallel : runs concurrently with Job 2 (realtime_features_job);
           both consume from s3://coe-temp-ml/coe_temp_ml.db/kafka_parsed_efmtransfertxn_03 with independent checkpoints.
Output   : s3://coe-temp-ml/coe_temp_ml.db/live_inference_dirty_accounts/as_of_date/
        
            schema:
                trnsfr_out_acct_no: 帳號
                trnsfr_in_acct_no: 對手帳號
                txn_dttm: 交易時間
                source: efm_vasp(固定值)
                processed_datetime: 處理時間
                epoch_id: 批次編號
                as_of_date: 執行時間(partition)

            local: log/log_dirty_accounts/as_of_date/epoch/_started.json
"""

import logging
import sys
from src.config import now_tw
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src.config import load_config, s3_path
from src.progress import mark_inference_started
from src.spark_session import await_termination_with_retries, create_spark_from_config
from feature.vasp_rule import mark_crypto_txn, get_crypto_rules_as_of
from src.txn_preprocessing import rename_txn_cols
from src.schemas import VASP_FEATURE_SCHEMA

sys.path.insert(0, str(Path(__file__).parent.parent))
logger = logging.getLogger(__name__)


def make_process_batch(spark: SparkSession, cfg: dict, run_date=None):
    """
    parameters

    spark
    cfg: 設定檔
    run_date: 可指定as_of_date partitions(yyyy-mm-dd)
    """
    s3_cfg = cfg["s3"]
    paths = s3_cfg["paths"]
    log_path = cfg["local"]["log_dirty_accounts"]

    def process_batch(txn_df: DataFrame, epoch_id: int):
        """
        回傳值："completed" | "skipped" | "empty"

        Structured Streaming 的 foreachBatch 不理會回傳值，不影響原本 streaming 用法
        pipeline_runner.py 需靠回傳值判斷 job1 這一輪是否真的落地成功:
            若因逾時或例外被跳過，不能讓 cursor 前進，否則這個 offset 區間的資料就永遠遺失
        若失敗重試兩次，就直接讓 cursor 前進
        """
        if txn_df.rdd.isEmpty():
            return "empty"

        today = run_date or now_tw().strftime("%Y-%m-%d")

        try:
            txn_df = rename_txn_cols(txn_df).filter(F.col("txn_result") == 1).cache()

            # 取得有與 vasp 交易的待更新帳號
            crypto_rules = get_crypto_rules_as_of(
                spark, s3_path(cfg, paths["crypto_acct_rule"])
            )
            dirty_accts = (
                mark_crypto_txn(txn_df, crypto_rules)
                .filter(F.col("is_crypto") == 1)
                .withColumn("txn_dttm", F.col("txn_dttm"))
                .select("trnsfr_out_acct_no", "trnsfr_in_acct_no", "txn_dttm")
                .distinct()
                .withColumn("source", F.lit("efm_vasp"))
                .withColumn("processed_datetime", F.current_timestamp())
                .withColumn("epoch_id", F.lit(epoch_id).cast("long"))
                .withColumn("as_of_date", F.lit(today))
            )

            dirty_accts.write.mode("append").partitionBy("as_of_date").parquet(
                s3_path(cfg, paths["dirty_accounts"])
            )

            acct_count = dirty_accts.count()

            # 這 readStream 模式才有值
            source_files = [
                r.f
                for r in txn_df.select(F.input_file_name().alias("f"))
                .distinct()
                .collect()
                if r.f
            ]
            mark_inference_started(
                prefix=log_path,
                as_of_date=today,
                epoch_id=epoch_id,
                batch_count=acct_count,
                source_files=source_files,
            )
            logger.info(
                "epoch %d: wrote %d dirty accounts for date=%s",
                epoch_id,
                acct_count,
                today,
            )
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
                raise
            logger.error(
                "epoch %d: unhandled exception — exceeded %d retries, permanently "
                "skipping this batch (these accounts will NOT enter the inference "
                "pipeline via job4 — manual investigation required): %s",
                epoch_id,
                max_batch_retries,
                exc,
                exc_info=True,
            )
            return "skipped"

    return process_batch


def main():
    cfg = load_config()
    spark = create_spark_from_config("DirtyAccountJob", cfg)
    paths = cfg["s3"]["paths"]

    # TODO: schema, readStream
    raw_stream = (
        spark.readStream.format("parquet")
        .schema(VASP_FEATURE_SCHEMA)
        .option("recursiveFileLookup", "true")
        .load(s3_path(cfg, paths["kafka_parsed_efm"]))
    )

    checkpoint = s3_path(cfg, paths["checkpoints"], "dirty_account")
    query = (
        raw_stream.writeStream.outputMode("append")
        .foreachBatch(make_process_batch(cfg))
        .option("checkpointLocation", checkpoint)
        .trigger(processingTime=cfg["spark"]["trigger_interval"])
        .start()
    )

    await_termination_with_retries(query, "DirtyAccountJob")


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    main()
