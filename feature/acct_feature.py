from pyspark.sql import functions as F


def get_max_partition(spark, parquet_path, partition_col):
    """取最大 partition"""
    df = spark.read.parquet(parquet_path)
    return df.select(F.max(partition_col)).collect()[0][0]


def get_unify_acct(spark, path):
    """統治帳戶"""
    return (
        spark.read.parquet(path)
        .select(
            F.trim("unify_account_nbr").alias("account_nbr"),
            F.lit(1).alias("is_unified_account"),
        )
        .distinct()
    )


def get_bns_deposit_flags(spark, path):
    """帳戶類型"""
    return spark.read.parquet(path).select(
        F.trim("account_nbr").alias("account_nbr"),
        F.col("dep_acct_code"),
        # 定存 flag
        F.when(F.col("dep_acct_code") == "T", 1).otherwise(0).alias("is_time_deposit"),
        # 支存 flag
        F.when(F.col("dep_acct_code") == "Q", 1)
        .otherwise(0)
        .alias("is_demand_deposit"),
    )


def get_restriction_by_detail(spark, path, as_of_date, black_list_code="22,23"):
    """近一年內解管紀錄"""
    df = spark.read.parquet(path)

    latest_partition = get_max_partition(spark, path, "update_date")
    one_year_ago = F.date_add(F.lit(as_of_date), -365)

    return (
        df.filter(
            (F.col("black_list_source") == "bns_dep_stop_txn")
            & (F.col("black_list_detail").isin(black_list_code.split(",")))
            & (F.col("update_date") == latest_partition)
            & (F.col("expected_end_date") > one_year_ago)
            & (F.col("expected_end_date") <= as_of_date)
        )
        .select(
            F.trim("account_nbr").alias("account_nbr"),
            F.lit(1).alias("has_restriction_release"),
        )
        .distinct()
    )


def get_ind250_score_account(spark, parquet_path):
    """警示分(含AO, membership)"""
    latest_partition = get_max_partition(spark, parquet_path, "as_of_date")

    df = spark.read.parquet(parquet_path)
    return df.filter(df.as_of_date == latest_partition).select(
        "account_nbr",
        "customer_id",
        F.col("ao").alias("has_ao"),
        "membership",
        F.col("ao_membership_flag").alias("has_ao_membership"),
        F.col("is_sb_flag").alias("is_sb_account"),
        "ind250_score",
    )
