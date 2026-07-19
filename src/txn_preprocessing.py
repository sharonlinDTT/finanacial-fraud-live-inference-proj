from pyspark.sql import functions as F


def get_txn_success_flag():
    """判斷EFM請求交易是否成功:
    1: 成功
    0: 失敗"""
    decision = F.col("decision")
    confirm = F.col("confirm_decision")
    same = decision == confirm

    return (
        F.when((decision == "A") & same, 1)
        .when(decision.isin("DC", "D3") & same, 1)
        .when(decision.isin("DB", "DA", "D2", "D1") & same, 1)
        .when(decision.isin("DB", "DA", "D2", "D1") & (confirm == "Z"), 1)
        .when(confirm.isNull(), 1)
        .when(decision.isin("DF", "D6") & same, 0)
        .when(decision.isin("DB", "DA", "D2", "D1") & (confirm == "C"), 0)
        .when(confirm == "B", 0)
        .otherwise(0)
    )


def preprocess_stream_txn(df):
    """交易資料前處理"""
    df = df.withColumn("txn_result", get_txn_success_flag()).withColumn(
        "trans_datetime",
        F.concat(
            F.substring(F.col("trans_date"), 1, 11),  # YYYY-MM_DD
            F.substring(F.col("trans_time"), -10, 8),  # HH:MM:SS
        ),
    )

    return df


def rename_txn_cols(df):
    """為計算vasp特徵，統一交易欄位名稱"""
    col_mapping = {
        "payer_bank_id": "trnsfr_out_bank_no",  # 匯款銀行代碼
        "payer_acct_id": "trnsfr_out_acct_no",  # 匯款帳號
        "trans_datetime": "txn_dttm",
        "amt": "txn_amt",
        "payee_bank_id": "trnsfr_in_bank_no",  # 受款銀行代碼
        "payee_acct_id": "trnsfr_in_acct_no",  # 受款帳號
        "trn_num": "fisc_stan_no",  # 交易識別碼
    }

    for old_col, new_col in col_mapping.items():
        if old_col in df.columns:
            df = df.withColumnRenamed(old_col, new_col)

    return df
