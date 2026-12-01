import os
import time
import pickle

import pandas as pd
import numpy as np

import pyspark.sql.functions as F
from pyspark.sql import types as T
from pyspark.sql import SparkSession
from pyspark.sql.window import Window

from datetime import datetime, timedelta, date
from dateutil.relativedelta import relativedelta

from real_time.feature.acct_feature import (
    get_ind250_score_account,
    get_restriction_by_detail,
    get_bns_deposit_flags,
    get_unify_acct,
    get_bns_customer_industry_code,
    get_industry_code,
)

from real_time.src.config import load_config, s3_path


# ============================================================
# 建立 Kubeflow SparkSession
# ============================================================
def create_spark_session():

    access_key_id = ""
    access_secret_key = ""

    spark = (
        SparkSession.builder.appName("real_time_cash_flow")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.access.key", access_key_id)
        .config("spark.hadoop.fs.s3a.secret.key", access_secret_key)
        .config("spark.hadoop.fs.s3a.endpoint", "http://10.248.48.5:9020")
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
        )
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.driver.memory", "125g")
        .config("spark.driver.cores", "19")
        .config("spark.driver.maxResultSize", "16g")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    return spark


# ============================================================
# 等待前期金流來源資料到位
# ============================================================
def wait_for_source_data(spark, run_date_save, sleep_seconds=150, max_retry=48):

    check_path = (
        "s3a://dp-fafp-mcif/"
        "dp_fafp_mcif.db/"
        "daas_fafp_flow_req_result_raw/"
        "data_date={}/".format(run_date_save)
    )

    last_error = None

    for retry in range(1, max_retry + 1):

        try:
            # 重新取得路徑資訊，避免 Spark 使用舊的 metadata
            try:
                spark.catalog.refreshByPath(check_path)
            except Exception:
                pass

            # 實際嘗試讀取該日期 partition
            source_df = spark.read.parquet(check_path)

            # 觸發 Spark action，確認 Parquet 實際可讀
            source_df.limit(1).count()

            print(
                "[SUCCESS] 來源資料已可讀：{} ({})".format(
                    check_path, datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                )
            )

            return True

        except Exception as e:
            last_error = str(e)

            print(
                "[WAIT] 第 {}/{} 次檢查，{} 資料尚未可讀，"
                "{}秒後重試... ({})".format(
                    retry,
                    max_retry,
                    run_date_save,
                    sleep_seconds,
                    datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                )
            )

            print("[WAIT] 錯誤摘要：{}".format(last_error.replace("\n", " ")[:1000]))

            try:
                spark.catalog.clearCache()
            except Exception:
                pass

            if retry < max_retry:
                time.sleep(sleep_seconds)

    raise Exception(
        "等待來源資料逾時，已重試 {} 次：{}；最後錯誤：{}".format(
            max_retry,
            check_path,
            (last_error.replace("\n", " ")[:1000] if last_error else "無錯誤訊息"),
        )
    )


# ============================================================
# UAT 標籤
# ============================================================
def uat_flag_check(run_date_save: str):

    if run_date_save >= "20261002":
        uat_flag_value = "0"

        print(run_date_save, "：online stage！uat_flag =", uat_flag_value)

    else:
        uat_flag_value = "1"

        print(run_date_save, "：uat stage！uat_flag =", uat_flag_value)

    return uat_flag_value


# ============================================================
# 前期金流結果
# ============================================================
def cash_flow_base(spark, run_date_save):

    s3_path_read = (
        "s3a://dp-fafp-mcif/" "dp_fafp_mcif.db/" "daas_fafp_flow_req_result_raw/"
    )

    cols_use = [
        "flow_request_no",
        "trf_from_acct_nbr",
        "trf_from_bank_id",
        "trf_from_acct_status",
        "trf_to_acct_nbr",
        "trf_to_bank_id",
        "trf_to_acct_status",
        "flow_level",
        "data_date",
    ]

    result_raw = (
        spark.read.parquet(s3_path_read)
        .filter(F.col("data_date") == run_date_save)
        .select(*cols_use)
        .distinct()
    )

    result_raw = result_raw.withColumn(
        "data_date",
        F.date_format(
            F.to_date(F.col("data_date").cast("string"), "yyyyMMdd"), "yyyy-MM-dd"
        ),
    )

    df = (
        result_raw.filter(F.col("flow_level") == "01")
        .select("data_date", "flow_request_no", "trf_to_acct_nbr", "trf_to_acct_status")
        .distinct()
        .cache()
    )

    # 依 trf_to_acct_status 優先順序取一筆
    w = Window.partitionBy("flow_request_no").orderBy(F.desc("trf_to_acct_status"))

    df = (
        df.withColumn("row_num", F.row_number().over(w))
        .filter(F.col("row_num") == 1)
        .drop("row_num")
        .cache()
    )

    cc = [
        "flow_request_no",
        "trf_from_acct_nbr",
        "trf_from_bank_id",
        "data_date",
    ]

    df1 = (
        result_raw.filter(
            (F.col("flow_level") == "01") & (F.col("trf_from_acct_status") == "[02]")
        )
        .select(*cc)
        .distinct()
        .groupBy("flow_request_no", "data_date")
        .count()
        .withColumnRenamed("count", "level1_alert_cnt")
        .withColumn("flag_01_alert", F.lit(1))
        .cache()
    )

    df2 = (
        result_raw.filter(
            (F.col("flow_level").isin("01", "02"))
            & (F.col("trf_from_acct_status") == "[02]")
        )
        .select(*cc)
        .distinct()
        .groupBy("flow_request_no", "data_date")
        .count()
        .withColumnRenamed("count", "level2_alert_cnt")
        .withColumn("flag_02_alert", F.lit(1))
        .cache()
    )

    df3 = (
        result_raw.filter(
            (F.col("flow_level").isin("01", "02", "03"))
            & (F.col("trf_from_acct_status") == "[02]")
        )
        .select(*cc)
        .distinct()
        .groupBy("flow_request_no", "data_date")
        .count()
        .withColumnRenamed("count", "level3_alert_cnt")
        .withColumn("flag_03_alert", F.lit(1))
        .cache()
    )

    df_all = (
        df.join(df1, on=["data_date", "flow_request_no"], how="left")
        .join(df2, on=["data_date", "flow_request_no"], how="left")
        .join(df3, on=["data_date", "flow_request_no"], how="left")
        .fillna(
            {
                "level1_alert_cnt": 0,
                "level2_alert_cnt": 0,
                "level3_alert_cnt": 0,
                "flag_01_alert": 0,
                "flag_02_alert": 0,
                "flag_03_alert": 0,
            }
        )
        .withColumn(
            "inlevel2_alert_cnt", F.col("level2_alert_cnt") - F.col("level1_alert_cnt")
        )
        .withColumn(
            "inlevel3_alert_cnt", F.col("level3_alert_cnt") - F.col("level2_alert_cnt")
        )
        .cache()
    )

    # 儲存 STC
    stc_cash_flow_path = (
        "s3a://coe-temp-ml/" "coe_temp_ml.db/" "stc_live_inference_cashflow/"
    )

    (
        df_all.repartition("data_date")
        .write.mode("overwrite")
        .partitionBy("data_date")
        .parquet(stc_cash_flow_path)
    )

    return df_all


# ============================================================
# 排除條件標籤
# ============================================================
def gen_nonlist_flag(spark, cfg, df_all, run_date):

    # 防呆：因回流時間差跨日導致重複 trf_to_acct_nbr
    # 同一 account 僅保留最大 flow_request_no
    w = Window.partitionBy("trf_to_acct_nbr").orderBy(F.desc("flow_request_no"))

    df_all = (
        df_all.withColumn("row_num", F.row_number().over(w))
        .filter(F.col("row_num") == 1)
        .drop("row_num")
    )

    cols = [
        "data_date",
        "trf_to_acct_nbr",
        "level1_alert_cnt",
        "inlevel2_alert_cnt",
        "inlevel3_alert_cnt",
    ]

    df_output = df_all.select(*cols)

    rename_dict = {
        "trf_to_acct_nbr": "account_nbr",
        "data_date": "as_of_date",
        "level1_alert_cnt": "feature_01",
        "inlevel2_alert_cnt": "feature_02",
        "inlevel3_alert_cnt": "feature_03",
    }

    for old_name, new_name in rename_dict.items():
        df_output = df_output.withColumnRenamed(old_name, new_name)

    # 排除條件來源路徑
    s3_cfg = cfg["s3"]
    paths = s3_cfg["paths"]

    ind250_path = s3_path(
        cfg, paths["ind250_score_account"], bucket="coe-temp-riskrating"
    )

    black_list_path = s3_path(cfg, paths["sta_black_list"])

    bns_deposit_path = s3_path(cfg, paths["bns_deposit"], bucket="dp-bns-mcif")

    unify_acct_path = s3_path(cfg, paths["nv_dp_unify_acct"], bucket="dp-bns-mcif")

    bns_customer_path = s3_path(cfg, paths["bns_customer"], bucket="dp-bns-mcif")

    today = run_date or datetime.now().date().strftime("%Y-%m-%d")

    # IND250
    ind250_acct = get_ind250_score_account(spark, ind250_path)

    # 近一年解管 15、22、23
    restriction_list = get_restriction_by_detail(spark, black_list_path, today)

    # 近一年徵信紀錄
    black_list = get_restriction_by_detail(
        spark,
        black_list_path,
        today,
        black_list_code="20,22,40",
        mode="bns_rstri_cust_detail",
    )

    # 帳戶類別 flag
    bns_deposit_flags = get_bns_deposit_flags(spark, bns_deposit_path)

    # 統治帳戶 flag
    unify_acct = get_unify_acct(spark, unify_acct_path)

    # BNS customer industry_code
    bns_customer = get_bns_customer_industry_code(spark, bns_customer_path)

    industry_code_holder = get_industry_code(spark).cache()

    current_timestamp = F.current_timestamp()

    features_df = (
        df_output.join(ind250_acct, on="account_nbr", how="inner")
        .join(restriction_list, on="account_nbr", how="left")
        .join(black_list, on="customer_id", how="left")
        .join(bns_deposit_flags, on="account_nbr", how="left")
        .join(unify_acct, on="account_nbr", how="left")
        .join(bns_customer, on="customer_id", how="left")
        .join(industry_code_holder, on="ctcb_industry_code", how="left")
        .withColumn("has_ao", F.regexp_replace(F.col("has_ao"), r"\.0$", ""))
        .withColumn("has_ao_membership", F.col("has_ao_membership").cast("string"))
        .withColumn(
            "is_sb_account", F.regexp_replace(F.col("is_sb_account"), r"\.0$", "")
        )
        .withColumn("is_unified_account", F.col("is_unified_account").cast("string"))
        .withColumn("is_time_deposit", F.col("is_time_deposit").cast("string"))
        .withColumn("is_demand_deposit", F.col("is_demand_deposit").cast("string"))
        .withColumn(
            "has_restriction_release", F.col("has_restriction_release").cast("string")
        )
        .withColumn("has_black_release", F.col("has_black_release").cast("string"))
        # 判斷是否為籌備處帳號
        .withColumn(
            "is_preparatory_account",
            F.when(
                F.regexp_replace(F.col("customer_id"), r"\s+", "").rlike(
                    r"^[A-Za-z]\d+[A-Za-z]$"
                ),
                F.lit("1"),
            ).otherwise(F.lit("0")),
        )
        # Kafka 欄位
        .withColumn("trace_id", F.expr("uuid()"))
        .withColumn(
            "request_id",
            F.concat(
                F.lit("HADP_"),
                F.date_format(current_timestamp, "yyyyMMddHHmmssSSS"),
                F.lit("_"),
                F.lpad((F.rand() * 1000).cast("int"), 3, "0"),
            ),
        )
        .withColumn(
            "event_time", F.date_format(current_timestamp, "yyyy-MM-dd HH:mm:ss.SSS")
        )
        .withColumn("processed_datetime", current_timestamp)
        # 預開目前都不會是虛擬帳號
        .withColumn("is_virtual_account", F.lit("0"))
        .fillna(
            {
                "is_unified_account": "0",
                "is_time_deposit": "0",
                "is_demand_deposit": "0",
                "has_restriction_release": "0",
                "is_nonhighrisk_industry": "0",
                "has_black_release": "0",
            }
        )
    )

    return features_df


# ============================================================
# 輸出欄位格式
# ============================================================
def output_format_df(features_df, uat_flag_value):

    # 新增預開特徵欄位
    for i in range(4, 21):
        features_df = features_df.withColumn("feature_{:02d}".format(i), F.lit("0"))

    # 名單排除條件
    filter_list_conditions = (
        (F.col("has_ao_membership") == "0")
        & (F.col("is_sb_account") == "0")
        & (F.col("is_unified_account") == "0")
        & (F.col("is_time_deposit") == "0")
        & (F.col("is_demand_deposit") == "0")
        & (F.col("has_restriction_release") == "0")
        & (F.col("is_preparatory_account") == "0")
        & (F.col("is_virtual_account") == "0")
        & (F.col("is_nonhighrisk_industry") == "0")
        & (F.col("has_black_release") == "0")
    )

    # 特徵條件
    filter_feature_conditions = (F.col("feature_01") >= 2) & (F.col("feature_02") >= 3)

    features_df = features_df.withColumn(
        "is_matched",
        F.when(filter_list_conditions & filter_feature_conditions, F.lit(1)).otherwise(
            F.lit(0)
        ),
    )

    features_df = (
        features_df.withColumn("matched_reasons", F.lit('["SS前期金流異常"]'))
        .withColumn("pattern_version", F.lit("2026-10-02"))
        .withColumn("reason", F.lit("SS前期金流異常"))
        .withColumn("uat_flag", F.lit(uat_flag_value))
    )

    long_cols = [
        "crypto_txn_cnt_30d",
        "txn_amt_sum_30d",
        "txn_amt_sum_7d",
        "crypto_txn_cnt_7d",
        "crypto_passthrough_flag_7d",
        "crypto_failed_txn_cnt_7d",
    ]

    for col_name in long_cols:
        features_df = features_df.withColumn(col_name, F.lit(None).cast("long"))

    features_df = features_df.withColumn("epoch_id", F.lit(None).cast("int"))

    # Feature 格式調整
    features_df = (
        features_df.withColumn("feature_01", F.col("feature_01").cast("string"))
        .withColumn("feature_02", F.col("feature_02").cast("string"))
        .withColumn("feature_03", F.col("feature_03").cast("string"))
        .withColumn("as_of_date", F.col("as_of_date").cast("date"))
    )

    output_cols = [
        "account_nbr",
        "crypto_txn_cnt_30d",
        "txn_amt_sum_30d",
        "customer_id",
        "has_ao",
        "membership",
        "has_ao_membership",
        "is_sb_account",
        "ind250_score",
        "has_restriction_release",
        "dep_acct_code",
        "is_time_deposit",
        "is_demand_deposit",
        "is_unified_account",
        "trace_id",
        "is_virtual_account",
        "is_preparatory_account",
        "feature_01",
        "feature_02",
        "feature_03",
        "feature_04",
        "feature_05",
        "feature_06",
        "feature_07",
        "feature_08",
        "feature_09",
        "feature_10",
        "feature_11",
        "feature_12",
        "feature_13",
        "feature_14",
        "feature_15",
        "feature_16",
        "feature_17",
        "feature_18",
        "feature_19",
        "feature_20",
        "matched_reasons",
        "is_matched",
        "pattern_version",
        "reason",
        "epoch_id",
        "processed_datetime",
        "ctcb_industry_code",
        "crypto_txn_cnt_7d",
        "txn_amt_sum_7d",
        "is_nonhighrisk_industry",
        "request_id",
        "event_time",
        "crypto_passthrough_flag_7d",
        "crypto_failed_txn_cnt_7d",
        "has_black_release",
        "uat_flag",
        "as_of_date",
    ]

    output_df = features_df.select(*output_cols).distinct()

    return output_df


# ============================================================
# Gen nonlist、格式調整及寫檔 Retry
# ============================================================
def execute_with_retry(
    spark,
    cfg,
    df_all,
    run_date,
    uat_flag_value,
    features_vector_path,
    max_retry=30,
    sleep_seconds=360,
):

    for retry in range(1, max_retry + 1):

        try:
            print(
                "[START] retry={}/{} ({})".format(
                    retry, max_retry, datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                )
            )

            # 排除條件標籤
            features_df = gen_nonlist_flag(spark, cfg, df_all, run_date)

            # 調整輸出格式
            output_df = output_format_df(features_df, uat_flag_value)

            # Check
            matched_count = output_df.filter(F.col("is_matched") == 1).count()

            print("排除特定名單後數量：", matched_count)

            # 寫完整 feature table
            (
                output_df.repartition("as_of_date")
                .write.mode("overwrite")
                .partitionBy("as_of_date")
                .parquet(features_vector_path)
            )

            print(
                "[SUCCESS] completed ({})".format(
                    datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                )
            )

            return

        except Exception as e:
            err = str(e)
            err_lower = err.lower()

            retryable_error = any(
                keyword in err_lower
                for keyword in [
                    "filenotfound",
                    "underlying files have been updated",
                    "refresh table",
                    "unable to infer schema for parquet",
                ]
            )

            if retryable_error:
                print(
                    "[WAIT] Source table updating，"
                    "retry={}/{}，{}秒後重試... ({})".format(
                        retry,
                        max_retry,
                        sleep_seconds,
                        datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                    )
                )

                print("[WAIT] 錯誤摘要：{}".format(err.replace("\n", " ")[:1500]))

                try:
                    spark.catalog.clearCache()
                except Exception:
                    pass

                if retry < max_retry:
                    time.sleep(sleep_seconds)
                    continue

            # 非來源更新類錯誤，或已達重試上限
            raise


# ============================================================
# Main
# ============================================================
def main():

    cfg = load_config()
    s3_cfg = cfg["s3"]
    paths = s3_cfg["paths"]

    # Kubeflow 使用原生 SparkSession
    spark = create_spark_session()

    run_date = str(datetime.now().date())
    run_date_save = run_date.replace("-", "")

    print("start：", run_date_save)

    # 等待來源資料落地
    # 由 Spark 檢查 S3 Parquet
    wait_for_source_data(
        spark=spark, run_date_save=run_date_save, sleep_seconds=150, max_retry=48
    )

    uat_flag_value = uat_flag_check(run_date_save)

    df_all = cash_flow_base(spark, run_date_save).cache()

    before_count = df_all.filter(
        (F.col("level1_alert_cnt") >= 2) & (F.col("inlevel2_alert_cnt") >= 3)
    ).count()

    print("排除特定名單前數量：", before_count)

    execute_with_retry(
        spark=spark,
        cfg=cfg,
        df_all=df_all,
        run_date=run_date,
        uat_flag_value=uat_flag_value,
        features_vector_path=s3_path(cfg, paths["features_vector_pre"]),
        max_retry=30,
        sleep_seconds=360,
    )

    print("寫檔完成：", datetime.now())


if __name__ == "__main__":
    main()
