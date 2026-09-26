"""
每日計算過去五天的vasp特徵值(batch，用於即時)

Intput:
    coe_temp_ml.crypto_acct_rule
    dp_prvt_mcif.nv_txn_auto_fin

Output:
    coe_temp_ml.stc_live_inference_vasp (partition: trnsfr_out_acct_no+as_of_date)
        trnsfr_out_acct_no
        crypto_txn_cnt_1d
        crypto_txn_amt_1d
        crypto_passthrough_flag_1d
        crypto_failed_txn_cnt_1d
        as_of_date

    每日更新帳號清單，用於housekeeping
    coe_temp_ml.stc_live_inference_vasp_account_list (partition: as_of_date)
        trnsfr_out_acct_no
        as_of_date
"""

import logging
import pandas as pd
from datetime import datetime, timedelta
from dateutil.relativedelta import relativedelta

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T

from vasp_rule import *

from coding_utils import Logger, Spark

Logger().set_logging_fmt()

_SUCCESS_CODES = ("0000", "4001")


def is_batch_success_default(df: DataFrame) -> F.Column:
    return F.col("resp_cd").isin(*_SUCCESS_CODES)


def is_batch_failed_default(df: DataFrame) -> F.Column:
    return ~is_batch_success_default(df)


def is_stream_success_default(df: DataFrame) -> F.Column:
    return F.col("txn_result") == 1


def is_stream_failed_default(df: DataFrame) -> F.Column:
    return ~is_stream_success_default(df)


def _mark_crypto_out_txn(
    df_txn: DataFrame,
    df_crypto_latest: DataFrame,
    start: str,
    cutoff: str,
    status_predicate,
) -> DataFrame:
    """篩出 [start, cutoff) 區間內，bank 822 轉出、且符合 status_predicate、
    對象為虛幣帳號的交易

    daily（1d）與非 daily（7d/30d）共用同一套篩選邏輯，差異只在於：
    - start/cutoff 窗口長度
    - status_predicate（可傳成功或失敗判定；batch 用 is_batch_*_default，
      stream 用 is_stream_*_default）
    """
    df = (
        df_txn.filter(F.substring("trnsfr_out_bank_no", 1, 3) == "822")
        .filter(status_predicate(df_txn))
        .filter(F.col("txn_dttm") >= start)
        .filter(F.col("txn_dttm") < cutoff)
    )
    return mark_crypto_txn(df, df_crypto_latest).filter(F.col("is_crypto") == 1)


def _aggregate_cnt_amt(df_crypto_win: DataFrame, suffix: str) -> DataFrame:
    """依 trnsfr_out_acct_no 彙總交易次數與金額，欄名依 suffix 命名"""
    txn_amt = F.col("txn_amt").cast(T.LongType())
    return df_crypto_win.groupBy("trnsfr_out_acct_no").agg(
        F.count("*").alias(f"crypto_txn_cnt_{suffix}"),
        F.sum(txn_amt).alias(f"crypto_txn_amt_{suffix}"),
    )


def compute_passthrough_flag(
    df_txn: DataFrame,
    df_out_crypto_win: DataFrame,
    start: str,
    cutoff: str,
    suffix: str,
    success_predicate=is_batch_success_default,
) -> DataFrame:
    """指定窗口 [start, cutoff) 內，是否有任一筆出金至虛幣帳號，其往前 30 分鐘內
    所有入金加總與該筆出金比值在 0.8~1.2 之間的旗標。

    入金時間起點往前多抓 30 分鐘，確保窗口邊界的出金交易不漏掉對應入金。
    suffix 決定輸出欄名（如 "7d"、"30d"、"1d"），
    success_predicate 依資料來源不同而不同。
    """
    start_buf = (
        datetime.strptime(start, "%Y-%m-%d %H:%M:%S") - timedelta(minutes=30)
    ).strftime("%Y-%m-%d %H:%M:%S")

    # 所有入金至 822 帳號的成功交易
    df_in = (
        df_txn.filter(F.substring("trnsfr_in_bank_no", 1, 3) == "822")
        .filter(success_predicate(df_txn))
        .filter(F.col("txn_dttm") >= start_buf)
        .filter(F.col("txn_dttm") < cutoff)
        .select(
            F.col("trnsfr_in_acct_no").alias("acct_no"),
            F.col("txn_dttm").alias("in_dttm"),
            F.col("txn_amt").cast(T.LongType()).alias("in_amt"),
        )
        .filter(F.col("in_amt") > 0)
    )

    # 出金至虛幣帳號；以 fisc_stan_no 作為各筆出金的識別 key
    df_out = df_out_crypto_win.select(
        F.col("trnsfr_out_acct_no").alias("acct_no"),
        F.col("txn_dttm").alias("out_dttm"),
        F.col("txn_amt").cast(T.LongType()).alias("out_amt"),
        F.col("fisc_stan_no").alias("out_txn_id"),
    ).filter(F.col("out_amt") > 0)

    # Range join：每筆出金 x 其前 30 分鐘內的所有入金（同帳號）
    df_pairs = (
        df_out.join(df_in, "acct_no")
        .filter(F.col("in_dttm") < F.col("out_dttm"))
        .filter((F.unix_timestamp("out_dttm") - F.unix_timestamp("in_dttm")) <= 1800)
    )

    # 彙總每筆出金對應的入金加總，再比值篩選
    df_matched = (
        df_pairs.groupBy("out_txn_id", "acct_no", "out_amt")
        .agg(F.sum("in_amt").alias("sum_in_amt"))
        .filter(
            (F.col("sum_in_amt") / F.col("out_amt") >= 0.8)
            & (F.col("sum_in_amt") / F.col("out_amt") < 1.2)
        )
    )

    return (
        df_matched.select(F.col("acct_no").alias("trnsfr_out_acct_no"))
        .distinct()
        .withColumn(f"crypto_passthrough_flag_{suffix}", F.lit(1))
    )


def compute_failed_crypto_cnt(
    df_txn: DataFrame,
    df_crypto_latest: DataFrame,
    start: str,
    cutoff: str,
    suffix: str,
    failed_predicate=is_batch_failed_default,
) -> DataFrame:
    """指定窗口 [start, cutoff) 內，轉帳至虛幣帳號但失敗的次數。

    failed_predicate 依資料來源不同而不同。
    """
    df_crypto_failed = _mark_crypto_out_txn(
        df_txn, df_crypto_latest, start, cutoff, failed_predicate
    )
    return df_crypto_failed.groupBy("trnsfr_out_acct_no").agg(
        F.count("*").alias(f"crypto_failed_txn_cnt_{suffix}")
    )


def compute_passthrough_flag_daily(
    df_txn: DataFrame,
    df_crypto: DataFrame,
    start_day: str,
    end_day: str,
    success_predicate=is_stream_success_default,
    failed_predicate=is_stream_failed_default,
) -> DataFrame:
    """每個 bank 822 帳號對虛擬貨幣帳號的轉帳特徵（當日，[start_day, end_day)）

    Parameters
    ----------
    df_txn : 即時交易資料，成功/失敗判定預設用 is_stream_*_default
    df_crypto : crypto_acct_rule
    start_day : 起始時間，格式 "YYYY-MM-DD HH:MM:SS"
    end_day : 截止時間，格式 "YYYY-MM-DD HH:MM:SS"
    success_predicate / failed_predicate : 可依資料來源覆寫；
        若改吃批次資料，改傳 is_batch_success_default / is_batch_failed_default

    Returns
    -------
    DataFrame，欄位：
        trnsfr_out_acct_no,
        crypto_txn_cnt_1d,
        crypto_txn_amt_1d,
        crypto_passthrough_flag_1d,
        crypto_failed_txn_cnt_1d

    """

    # 1. 成功 VASP 出金
    df_crypto_1d = _mark_crypto_out_txn(
        df_txn, df_crypto, start_day, end_day, success_predicate
    )
    # 交易成功次數、交易金額
    df_1d = _aggregate_cnt_amt(df_crypto_1d, "1d")

    # 快進快出旗標
    df_passthrough = compute_passthrough_flag(
        df_txn,
        df_crypto_1d,
        start_day,
        end_day,
        suffix="1d",
        success_predicate=success_predicate,
    )
    # 失敗的虛幣轉帳次數
    df_failed = compute_failed_crypto_cnt(
        df_txn,
        df_crypto,
        start_day,
        end_day,
        suffix="1d",
        failed_predicate=failed_predicate,
    )

    return (
        df_1d.join(df_passthrough, "trnsfr_out_acct_no", "left")
        .join(df_failed, "trnsfr_out_acct_no", "left")
        .fillna(
            {
                "crypto_txn_cnt_7d": 0,
                "crypto_txn_amt_7d": 0,
                "crypto_passthrough_flag_7d": 0,
                "crypto_failed_txn_cnt_7d": 0,
            }
        )
    )


def compute_crypto_transfer_features_daily(
    df_txn: DataFrame,
    df_crypto: DataFrame,
    start_day: str,
    end_day: str,
    success_predicate=is_stream_success_default,
    failed_predicate=is_stream_failed_default,
) -> DataFrame:
    """每個 bank 822 帳號對虛擬貨幣帳號的轉帳特徵（當日，[start_day, end_day)）

    Parameters
    ----------
    df_txn : efm（即時交易資料），成功/失敗判定預設用 is_stream_*_default
    df_crypto : crypto_acct_rule
    start_day : 起始時間，格式 "YYYY-MM-DD HH:MM:SS"
    end_day : 截止時間，格式 "YYYY-MM-DD HH:MM:SS"
    success_predicate / failed_predicate : 可依資料來源覆寫；
        若改吃批次資料，改傳 is_batch_success_default / is_batch_failed_default

    Returns
    -------
    DataFrame，欄位：
        trnsfr_out_acct_no,
        crypto_txn_cnt_1d,
        crypto_txn_amt_1d,
        crypto_passthrough_flag_1d,
        crypto_failed_txn_cnt_1d
    """

    df_crypto_1d = _mark_crypto_out_txn(
        df_txn, df_crypto, start_day, end_day, success_predicate
    )
    df_1d = _aggregate_cnt_amt(df_crypto_1d, "1d")

    df_passthrough = compute_passthrough_flag(
        df_txn,
        df_crypto_1d,
        start_day,
        end_day,
        suffix="1d",
        success_predicate=success_predicate,
    )
    df_failed = compute_failed_crypto_cnt(
        df_txn,
        df_crypto,
        start_day,
        end_day,
        suffix="1d",
        failed_predicate=failed_predicate,
    )

    return (
        df_1d.join(df_passthrough, "trnsfr_out_acct_no", "left")
        .join(df_failed, "trnsfr_out_acct_no", "left")
        .fillna(
            {
                "crypto_passthrough_flag_1d": 0,
                "crypto_failed_txn_cnt_1d": 0,
            }
        )
    )


def compute_crypto_transfer_features(
    df_txn: DataFrame,
    df_crypto: DataFrame,
    cutoff_date: str,
    success_predicate=is_batch_success_default,
    failed_predicate=is_batch_failed_default,
) -> DataFrame:
    """每個 bank 822 帳號對虛擬貨幣帳號的轉帳特徵 (cutoff_date 前 30 日內)

    Parameters
    ----------
    df_txn : nv_txn_auto_fin（批次資料），需涵蓋 cutoff_date 往前至少 30 日的資料，
        成功/失敗判定預設用 is_batch_*_default
    df_crypto : crypto_acct_rule
    cutoff_date : 截止日期，格式 "YYYY-MM-DD"
    success_predicate / failed_predicate : 可依資料來源覆寫；
        若改吃即時資料，改傳 is_stream_success_default / is_stream_failed_default

    Returns
    -------
    DataFrame，欄位：
        trnsfr_out_acct_no,
        crypto_txn_cnt_30d,        crypto_txn_amt_30d,
        crypto_txn_cnt_7d,         crypto_txn_amt_7d,
        crypto_passthrough_flag_7d,
        crypto_failed_txn_cnt_7d
    """
    cutoff_dt = datetime.strptime(cutoff_date, "%Y-%m-%d")

    cutoff_23 = cutoff_dt.strftime("%Y-%m-%d") + " 23:59:59"
    start_30d = (cutoff_dt - timedelta(days=29)).strftime("%Y-%m-%d %H:%M:%S")
    start_7d = (cutoff_dt - timedelta(days=6)).strftime("%Y-%m-%d %H:%M:%S")

    # 1. 30d 視窗、bank 822 轉出、成功交易、對象為虛幣帳號
    df_crypto_30d = _mark_crypto_out_txn(
        df_txn, df_crypto, start_30d, cutoff_23, success_predicate
    )
    # 2. 30d 統計
    df_30d = _aggregate_cnt_amt(df_crypto_30d, "30d")

    # 3. 7d 成功虛幣交易（從 30d 子集再縮窗口，重複使用）
    df_crypto_7d = df_crypto_30d.filter(F.col("txn_dttm") >= start_7d)
    df_7d = _aggregate_cnt_amt(df_crypto_7d, "7d")

    # 4. pass-through 旗標（7d）
    df_passthrough = compute_passthrough_flag(
        df_txn,
        df_crypto_7d,
        start_7d,
        cutoff_23,
        suffix="7d",
        success_predicate=success_predicate,
    )

    # 5. 失敗的虛幣轉帳次數（7d）
    df_failed = compute_failed_crypto_cnt(
        df_txn,
        df_crypto,
        start_7d,
        cutoff_23,
        suffix="7d",
        failed_predicate=failed_predicate,
    )

    # 7. 合併所有特徵，未出現的帳號補 0
    return (
        df_30d.join(df_7d, "trnsfr_out_acct_no", "left")
        .join(df_passthrough, "trnsfr_out_acct_no", "left")
        .join(df_failed, "trnsfr_out_acct_no", "left")
        .fillna(
            {
                "crypto_txn_cnt_7d": 0,
                "crypto_txn_amt_7d": 0,
                "crypto_passthrough_flag_7d": 0,
                "crypto_failed_txn_cnt_7d": 0,
            }
        )
    )


def main():
    spark = Spark("newlocal", app_name="vasp").activate()

    today = str(datetime.today().date())

    # 取過去五天
    target_dates = [
        datetime.strptime(today, "%Y-%m-%d").date() + relativedelta(days=-i)
        for i in range(1, 6)
    ]

    df_crypto = get_crypto_acct_rule(spark).cache()

    target_cols = spark.table("coe_temp_ml.stc_live_inference_vasp").columns

    for target_date in target_dates:
        start_day = f"{target_date} 00:00:00"
        end_day = f"{target_date} 23:59:59"

        df_txn = spark.sql(f"""select * from dp_prvt_mcif.nv_txn_auto_fin 
            where txn_dt = '{target_date}'""").cache()

        try:
            if df_txn.rdd.isEmpty():
                logging.warning(f"dp_prvt_mcif.nv_txn_auto_fin 沒有 {target_date} 資料")

            logging.info(f"取 dp_prvt_mcif.nv_txn_auto_fin txn_dt = {target_date}")

            res = (
                compute_crypto_transfer_features_daily(
                    df_txn,
                    df_crypto,
                    start_day=start_day,
                    end_day=end_day,
                    success_predicate=is_batch_success_default,
                    failed_predicate=is_batch_failed_default,
                )
                .withColumn("as_of_date", F.lit(target_date).cast("string"))
                .select(*target_cols)
            )
            logging.info("開始寫入 stc_live_inference_vasp")

            # (
            #     res.repartition(5)
            #     .write.mode("overwrite")
            #     .partitionBy(
            #         "trnsfr_out_acct_no",
            #         "as_of_date",
            #     )
            #     .saveAsTable("coe_temp_ml.stc_live_inference_vasp")
            # )

            res.repartition(5).write.insertInto(
                "coe_temp_ml.stc_live_inference_vasp", overwrite=True
            )

            logging.info("完成寫入 stc_live_inference_vasp")

            account_df = res.select(
                "trnsfr_out_acct_no",
                "as_of_date",
            ).distinct()

            logging.info("開始寫入 stc_live_inference_vasp_account_list")

            # first_time
            # (
            #     account_df.repartition(5)
            #     .write.mode("overwrite")
            #     .partitionBy("as_of_date")
            #     .saveAsTable("coe_temp_ml.stc_live_inference_vasp_account_list")
            # )

            account_df.repartition(5).write.insertInto(
                "coe_temp_ml.stc_live_inference_vasp_account_list", overwrite=True
            )

            logging.info("完成寫入 stc_live_inference_vasp_account_list")

        except Exception as e:
            logging.exception(
                "執行 VASP feature pipeline 失敗: %s",
                e,
            )
            raise


if __name__ == "__main__":
    main()
