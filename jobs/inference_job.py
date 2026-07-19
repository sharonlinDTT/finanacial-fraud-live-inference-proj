"""
Job 4 — Inference Job

Source   : s3://coe-temp-ml/coe_temp_ml.db/live_inference_dirty_accounts  (written by Job 3)
        s3://coe-temp-ml/coe_temp_ml.db/live_inference_realtime_features  (realtime features)
        s3://coe-temp-ml/coe_temp_ml.db/stc_live_inference_vasp/account  (batch features)

Output   : s3://coe-temp-ml/coe_temp_ml.db/live_inference_dirty_accounts/as_of_date/
            schema:
                account_nbr
                customer_id
                crypto_txn_cnt_30d
                txn_amt_sum_30d
                has_ao
                membership
                has_ao_membership
                is_sb_account
                ind250_score
                has_restriction_release: 近一年是否有解管紀錄
                dep_acct_code: 帳戶類別
                is_time_deposit: 是否為定存帳戶
                is_demand_deposit: 是否為支存帳戶
                is_unified_account: 是否為統治帳戶
                is_virtual_account: 是否為虛擬帳戶
                is_preparatory_account: 是否為籌備處帳戶
                matched_reasons: 所有符合的高風險原因
                is_matched: 是否即時管置
                pattern_version: 套用的 pattern 版本
                reason: 最後要送出的高風險原因
                processed_datetime
                epoch_id
                feature_01~20:預開
                trace_id: kafka unique key

           local: log/log_dirty_accounts/as_of_date/epoch/_completed.json
           kafke output
"""

import logging
import sys
from datetime import datetime, timedelta
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).parent.parent))

from src.config import load_config, s3_path, now_tw
from src.kafka_writer import write_to_kafka
from src.pattern_matcher import apply_patterns, load_pattern_config
from src.progress import mark_inference_completed
from src.spark_session import await_termination_with_retries, create_spark_from_config

from src.s3_utils import get_s3_client, gen_valid_s3_paths, read_partitioned_s3_parquet
from src.schemas import DIRTY_ACCOUNTS_SCHEMA
from src.kafka_event_builder import build_kafka_df
from feature.acct_feature import (
    get_ind250_score_account,
    get_restriction_by_detail,
    get_bns_deposit_flags,
    get_unify_acct,
)

logger = logging.getLogger(__name__)


def _read_feature_with_fallback(
    spark: SparkSession,
    acct_df: DataFrame,
    base_path: str,
    s3,
    max_collect: int,
    thread_executor: int,
    acct_col: str,
    feature_cols: dict,
) -> DataFrame:
    """
    通用讀取 + fallback helper

    feature_cols: {
        "col_name": default_value
    }
    """
    try:
        valid_paths = gen_valid_s3_paths(
            dirty_acct_df=acct_df,
            base_path=base_path,
            s3=s3,
            max_collect=max_collect,
            thread_executor=thread_executor,
            acct_col=acct_col,
        )

        df = read_partitioned_s3_parquet(
            spark,
            base_path=base_path,
            path_list=valid_paths,
        )

        df.take(1)
        return df

    except Exception:
        logger.warning(f"{base_path} not available, defaulting to zeros")

        df = acct_df
        for col, default in feature_cols.items():
            df = df.withColumn(col, F.lit(default))

        return df


def _build_features(
    spark: SparkSession,
    dirty_acct_df: DataFrame,
    today: str,
    s3,
    realtime_path: str,
    batch_path: str,
    max_collect: int,
    thread_executor: int,
) -> DataFrame:

    acct_df = dirty_acct_df.select("trnsfr_out_acct_no").distinct()

    today_date = datetime.strptime(today, "%Y-%m-%d")
    yesterday = today_date - timedelta(days=1)
    thirty_days_ago = today_date - timedelta(days=29)

    # realtime
    realtime_df = _read_feature_with_fallback(
        spark=spark,
        acct_df=acct_df,
        base_path=realtime_path,
        s3=s3,
        max_collect=max_collect,
        thread_executor=thread_executor,
        acct_col="trnsfr_out_acct_no",
        feature_cols={
            "crypto_txn_cnt_1d": 0,
            "crypto_txn_amt_1d": 0,
        },
    ).filter(F.col("as_of_date") == today)

    # batch
    batch_raw = _read_feature_with_fallback(
        spark=spark,
        acct_df=acct_df,
        base_path=batch_path,
        s3=s3,
        max_collect=max_collect,
        thread_executor=thread_executor,
        acct_col="trnsfr_out_acct_no",
        feature_cols={
            "crypto_txn_cnt_1d": 0,
            "crypto_txn_amt_1d": 0,
        },
    )

    batch_hist = (
        batch_raw.filter(F.col("as_of_date").between(thirty_days_ago, yesterday))
        .groupBy("trnsfr_out_acct_no")
        .agg(
            F.sum("crypto_txn_cnt_1d").alias("crypto_txn_cnt_29d"),
            F.sum("crypto_txn_amt_1d").alias("crypto_txn_amt_29d"),
        )
        .fillna(0)
    )

    result = (
        realtime_df.join(batch_hist, "trnsfr_out_acct_no", "left")
        .withColumn(
            "trnsfr_out_acct_no",
            F.lpad(F.col("trnsfr_out_acct_no").cast("string"), 16, "0"),
        )
        .fillna(
            {
                "crypto_txn_cnt_29d": 0,
                "crypto_txn_amt_29d": 0,
            }
        )
        .withColumn(
            "crypto_txn_cnt_30d",
            F.col("crypto_txn_cnt_1d") + F.col("crypto_txn_cnt_29d"),
        )
        .withColumn(
            "txn_amt_sum_30d",
            F.col("crypto_txn_amt_1d") + F.col("crypto_txn_amt_29d"),
        )
        .select(
            "trnsfr_out_acct_no",
            "crypto_txn_cnt_30d",
            "txn_amt_sum_30d",
        )
    )

    return result


def make_process_batch(
    spark: SparkSession, cfg: dict, pattern_config_holder: dict, run_date=None
):
    s3_cfg = cfg["s3"]
    paths = s3_cfg["paths"]

    s3 = get_s3_client(cfg)

    max_collect = s3_cfg["executor"]["max_collect"]
    thread_executor = s3_cfg["executor"]["thread_executor"]
    log_path = cfg["local"]["log_dirty_accounts"]

    realtime_path = s3_path(cfg, paths["realtime_features"])
    batch_path = s3_path(cfg, paths["batch_features"])
    ind250_path = s3_path(
        cfg, paths["ind250_score_account"], bucket="coe-temp-riskrating"
    )
    black_list_path = s3_path(cfg, paths["sta_black_list"])
    bns_deposit_path = s3_path(cfg, paths["bns_deposit"], bucket="dp-bns-mcif")
    unify_acct_path = s3_path(cfg, paths["nv_dp_unify_acct"], bucket="dp-bns-mcif")

    def process_batch(dirty_accts_df: DataFrame, epoch_id: int):
        if dirty_accts_df.rdd.isEmpty():
            return "empty"

        today = run_date or now_tw().strftime("%Y-%m-%d")

        try:
            if pattern_config_holder.get("config") is None:
                local_cfg = (
                    Path(__file__).parent.parent / "config" / "vasp_pattern_config.yaml"
                )
                pattern_config_holder["config"] = load_pattern_config(local_cfg)
            pattern_cfg = pattern_config_holder["config"]

            user_ids_df = dirty_accts_df.select("trnsfr_out_acct_no").distinct()
            user_count = user_ids_df.count()

            # Build feature vectors
            features_df = _build_features(
                spark=spark,
                dirty_acct_df=user_ids_df,
                today=today,
                s3=s3,
                realtime_path=realtime_path,
                batch_path=batch_path,
                max_collect=max_collect,
                thread_executor=thread_executor,
            ).withColumnRenamed("trnsfr_out_acct_no", "account_nbr")

            # ind250
            ind250_acct = get_ind250_score_account(spark, ind250_path)
            # 近一年解管22,23
            black_list = get_restriction_by_detail(spark, black_list_path, today)
            # 帳戶類別flag
            bns_deposit_flags = get_bns_deposit_flags(spark, bns_deposit_path)
            # 統治帳戶flag
            unify_acct = get_unify_acct(spark, unify_acct_path)

            features_df = (
                features_df.join(
                    ind250_acct,
                    on="account_nbr",
                    how="inner",
                )
                .join(
                    black_list,
                    on="account_nbr",
                    how="left",
                )
                .join(
                    bns_deposit_flags,
                    on="account_nbr",
                    how="left",
                )
                .join(
                    unify_acct,
                    on="account_nbr",
                    how="left",
                )
                # 欄位型別轉換
                .withColumn(
                    "crypto_txn_cnt_30d", F.col("crypto_txn_cnt_30d").cast("long")
                )
                .withColumn("txn_amt_sum_30d", F.col("txn_amt_sum_30d").cast("long"))
                .withColumn("has_ao", F.regexp_replace(F.col("has_ao"), r"\.0$", ""))
                .withColumn(
                    "has_ao_membership", F.col("has_ao_membership").cast("string")
                )
                .withColumn(
                    "is_sb_account",
                    F.regexp_replace(F.col("is_sb_account"), r"\.0$", ""),
                )
                .withColumn(
                    "is_unified_account", F.col("is_unified_account").cast("string")
                )
                .withColumn("is_time_deposit", F.col("is_time_deposit").cast("string"))
                .withColumn(
                    "is_demand_deposit", F.col("is_demand_deposit").cast("string")
                )
                .withColumn(
                    "has_restriction_release",
                    F.col("has_restriction_release").cast("string"),
                )
                # 判斷是否為籌備處帳號
                .withColumn(
                    "is_preparatory_account",
                    F.when(
                        F.regexp_like(
                            F.regexp_replace(F.col("customer_id"), r"\s+", ""),
                            r"^[A-Za-z]\d+[A-Za-z]$",
                        ),
                        "1",
                    ).otherwise("0"),
                )
                # kafka unique key
                .withColumn("trace_id", F.expr("uuid()"))
                # 預開: 目前都不會是虛擬
                .withColumn("is_virtual_account", F.lit("0"))
                .fillna(
                    {
                        "is_unified_account": "0",
                        "is_time_deposit": "0",
                        "is_demand_deposit": "0",
                        "has_restriction_release": "0",
                    }
                )
            )

            # 預開特徵欄位
            for i in range(1, 21):
                features_df = features_df.withColumn(f"feature_{i:02d}", F.lit("0"))

            # Apply pattern config
            result_df = (
                apply_patterns(features_df, pattern_cfg)
                .withColumn(
                    "reason", F.get_json_object(F.col("matched_reasons"), "$[0]")
                )
                .withColumn("epoch_id", F.lit(epoch_id))
                .withColumn("processed_datetime", F.current_timestamp())
                .withColumn("as_of_date", F.lit(today))
            )

            result_df.repartition(5).write.mode("append").partitionBy(
                "as_of_date"
            ).parquet(s3_path(cfg, paths["features_vector"]))

            matched_df = result_df.filter(F.col("is_matched") == 1).cache()
            matched_count = matched_df.count()
            # 檢核
            if matched_count > 30:
                logging.warning(
                    "matched_count exceeds threshold: %s (threshold=30), skip sending to Kafka.",
                    matched_count,
                )

            elif matched_count > 0:
                kafka_df = build_kafka_df(matched_df)
                write_to_kafka(
                    kafka_df,
                    cfg,
                    checkpoint_path=s3_cfg["checkpoints"][
                        "checkpoints_kafka_liveinference"
                    ],
                )

            logger.info(
                "epoch %d: users=%d matched=%d", epoch_id, user_count, matched_count
            )

            mark_inference_completed(
                prefix=log_path,
                as_of_date=today,
                epoch_id=epoch_id,
                batch_count=user_count,
                matched_count=matched_count,
            )
            return "completed"

        except Exception as exc:
            failure_count = 1
            max_batch_retries = 3

            if failure_count < max_batch_retries:
                logger.error(
                    "epoch %d: unhandled exception (attempt %d/%d) — re-raising so "
                    "Spark does NOT advance the checkpoint and retries this batch "
                    "(may produce duplicate inference_trail rows / Kafka alerts on retry): %s",
                    epoch_id,
                    failure_count,
                    max_batch_retries,
                    exc,
                    exc_info=True,
                )
                raise

            logger.error(
                "epoch %d: unhandled exception — exceeded %d retries, permanently "
                "skipping this batch (these accounts will NOT receive inference "
                "results this batch — manual investigation required): %s",
                epoch_id,
                max_batch_retries,
                exc,
                exc_info=True,
            )
            return "skipped"

    return process_batch


def main():
    cfg = load_config()
    spark = create_spark_from_config("InferenceJob", cfg)
    paths = cfg["s3"]["checkpoints"]

    # TODO: SCHEMA, readStream
    dirty_accounts_stream = (
        spark.readStream.format("parquet")
        .schema(DIRTY_ACCOUNTS_SCHEMA)
        .option("recursiveFileLookup", "true")
        .load(s3_path(cfg, paths["dirty_accounts"]))
    )

    pattern_config_holder: dict = {"config": None}
    process_batch = make_process_batch(spark, cfg, pattern_config_holder)

    checkpoint = s3_path(cfg, paths["checkpoints"], "inference")
    query = (
        dirty_accounts_stream.writeStream.outputMode("append")
        .foreachBatch(process_batch)
        .option("checkpointLocation", checkpoint)
        .trigger(processingTime=cfg["spark"]["trigger_interval"])
        .start()
    )

    await_termination_with_retries(query, "InferenceJob")


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    main()
