"""
Job 2 — Realtime Features Job
計算當日即時特徵

Source   : s3://coe-temp-ml/coe_temp_ml.db/kafka_parsed_efmtransfertxn_03  (written by Job 1)
Parallel : runs concurrently with Job 3 (dirty_accounts_job);
           both consume from s3://coe-temp-ml/coe_temp_ml.db/kafka_parsed_efmtransfertxn_03 with independent checkpoints.
Output   : s3://coe-temp-ml/coe_temp_ml.db/live_inference_realtime_features/trnsfr_out_acct_no/as_of_date/
            
            trnsfr_out_acct_no
            crypto_txn_cnt_1d
            crypto_txn_amt_1d
            crypto_passthrough_flag_1d
            crypto_failed_txn_cnt_1d
            as_of_date
"""

import logging
import sys
from pathlib import Path
from datetime import datetime

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).parent.parent))

from src.config import load_config, s3_path, now_tw
from src.schemas import VASP_FEATURE_SCHEMA
from src.spark_session import await_termination_with_retries, create_spark_from_config
from feature.vasp_feature import (
    get_crypto_rules_as_of,
    compute_crypto_transfer_features_daily,
)

from src.txn_preprocessing import rename_txn_cols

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

    def process_batch(txn_df: DataFrame, epoch_id: int):
        if txn_df.rdd.isEmpty():
            return "empty"

        if run_date:
            now = datetime.strptime(run_date, "%Y-%m-%d")
        else:
            now = now_tw()

        today = now.strftime("%Y-%m-%d")
        start_time = f"{today} 00:00:00"
        end_time = f"{today} 23:59:59"

        try:
            txn_df = rename_txn_cols(txn_df)

            # dedup by trace_id
            txn_df = txn_df.dropDuplicates(["trace_id"])

            df_crypto = get_crypto_rules_as_of(
                spark, s3_path(cfg, paths["crypto_acct_rule"])
            )
            features = (
                compute_crypto_transfer_features_daily(
                    txn_df, df_crypto, start_time, end_time
                )
                .withColumn(
                    "crypto_txn_cnt_1d", F.col("crypto_txn_cnt_1d").cast("long")
                )
                .withColumn(
                    "crypto_txn_amt_1d", F.col("crypto_txn_amt_1d").cast("long")
                )
                .withColumn(
                    "crypto_passthrough_flag_1d",
                    F.col("crypto_passthrough_flag_1d").cast("string"),
                )
                .withColumn(
                    "crypto_failed_txn_cnt_1d",
                    F.col("crypto_failed_txn_cnt_1d").cast("long"),
                )
                .withColumn(
                    "trnsfr_out_acct_no", F.col("trnsfr_out_acct_no").cast("string")
                )
                .withColumn("as_of_date", F.lit(today).cast("string"))
            )
            features.repartition(5).write.mode("overwrite").partitionBy(
                "trnsfr_out_acct_no", "as_of_date"
            ).parquet(s3_path(cfg, paths["realtime_features"]))

            batch_updated = features.count()
            logger.info(
                "epoch %d: realtime_features updated for %d users",
                epoch_id,
                batch_updated,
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
                "skipping this batch (realtime_features for this batch will stay stale "
                "— manual investigation required): %s",
                epoch_id,
                max_batch_retries,
                exc,
                exc_info=True,
            )

            return "skipped"

    return process_batch


def main():
    cfg = load_config()
    spark = create_spark_from_config("RealtimeFeaturesJob", cfg)

    s3_cfg = cfg["s3"]
    paths = s3_cfg["paths"]
    checkpoints = s3_cfg["checkpoints"]

    # TODO: Schema, readStream
    raw_stream = (
        spark.readStream.format("parquet")
        .schema(VASP_FEATURE_SCHEMA)
        .option("recursiveFileLookup", "true")
        .load(s3_path(cfg, paths["kafka_parsed_efm"]))
    )

    process_batch = make_process_batch(spark, cfg)

    checkpoint = s3_path(cfg, checkpoints["checkpoints_realtime_features"])
    query = (
        raw_stream.writeStream.outputMode("append")
        .foreachBatch(process_batch)
        .option("checkpointLocation", checkpoint)
        .trigger(processingTime=cfg["spark"]["trigger_interval"])
        .start()
    )

    await_termination_with_retries(query, "RealtimeFeaturesJob")


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    main()
