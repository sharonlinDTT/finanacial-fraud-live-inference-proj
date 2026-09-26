from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def get_crypto_acct_rule(spark) -> DataFrame:
    """取目前規則"""
    return spark.sql(
        "select bank_code, num_digit, rule from coe_temp_ml.crypto_acct_rule_current"
    )


def mark_crypto_txn(df: DataFrame, df_crypto_rules: DataFrame) -> DataFrame:
    """新增 is_crypto 欄位

    判斷規則：trnsfr_in_bank_no == bank_code 且
              left(trnsfr_in_acct_no, num_digit) == rule
    （帳號不去除前導零，直接取前 N 碼）
    """
    df_clean = df.select(
        "*",
        F.substring(F.trim(F.col("trnsfr_in_bank_no")), 1, 3).alias("bank_3"),
        F.trim(F.col("trnsfr_in_acct_no")).alias("acct"),
    )

    rules = df_crypto_rules.select(
        F.col("bank_code"), F.col("rule"), F.col("num_digit").cast("int")
    ).distinct()

    # join condition：substring(acct, 1, num_digit) == rule
    join_cond = (df_clean["bank_3"] == rules["bank_code"]) & (
        F.expr("substring(acct, 1, num_digit)") == rules["rule"]
    )

    df_joined = df_clean.join(rules, join_cond, "left")

    return df_joined.withColumn(
        "is_crypto", F.when(F.col("rule").isNotNull(), F.lit(1)).otherwise(F.lit(0))
    ).drop("bank_3", "acct", "bank_code", "rule", "num_digit")
