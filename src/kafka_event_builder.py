"""
Event Schema: 存款事故即時管制 (HADP)

{
    "trace_id": uuid,
    "event_time": "yyyy-MM-dd HH:mm:ss.SSS",
    "source_system": "HADP",
    "event_type": "存款事故即時管制",
    "data": {
        "requestId": "FAFP_yyyyMMddHHmmssSSS_rrr",  # rrr: 三碼隨機數
        "reqSystem": "HADP",
        "checkResult": "csv格式檢核結果 (Y/N)",
        "reqBody": {
            "PayerBankId": "822",        # 付款銀行代碼
            "PayerAcctId": "帳號",       # 付款帳號
            "PayerCurCode": "",          # 幣別（目前僅台幣，固定空值）
            "Reason": "疑似涉詐",        # 管制原因
            "ReasonCode": "22",          # 原因代碼
            "SetType": "A",              # 管制類型（固定 A = 僅管制）
            "txnCd": "0009091"           # 交易代碼（固定值）
        }
    }
}

checkResult 說明：
- 依以下 9 項檢核結果，以 Y/N 表示（Y:存在, N:不存在）
- 最終組成 CSV 字串，如:N,N,N,N,N,N,N,N,N

檢核項目：
1. 近一年不存 IN30 解管紀錄
2. 帳戶不可為虛擬帳戶
3. 帳戶不可為定存帳戶
4. 帳戶不可為支存帳戶
5. 帳戶不可為統治帳戶
6. 帳戶不可為統編戶
7. 帳戶不可為籌備處帳戶
8. 帳戶不可存在於 AO 表
9. 帳戶不可為 VIP 會員等級
"""

from pyspark.sql import functions as F


def build_kafka_df(
    df,
    source_system="HADP",
    event_type="存款事故即時管制",
    payer_bank_id="822",
    payer_cur_code="",
    reason_code="22",
    set_type="A",
    txn_cd="0009091",
):
    request_id_col = F.concat(
        F.lit("HADP_"),
        F.date_format(F.current_timestamp(), "yyyyMMddHHmmssSSS"),
        F.lit("_"),
        F.lpad((F.rand() * 1000).cast("int"), 3, "0"),
    )

    # 組 check_result: 0轉N
    check_result_col = F.concat_ws(
        ",",
        *[
            F.when(F.col(c) == 0, "N").otherwise(F.col(c).cast("string"))
            for c in [
                "has_restriction_release",  # 近一年是否有解管紀錄
                "is_virtual_account",  # 是否為虛擬帳戶
                "is_time_deposit",  # 是否為定存帳戶
                "is_demand_deposit",  # 是否為支存帳戶
                "is_unified_account",  # 是否為統治帳戶
                "is_sb_account",  # 是否為統編戶
                "is_preparatory_account",  # 是否為籌備處帳戶
                "has_ao",  # 是否有 AO 表
                "has_ao_membership",
            ]
        ]
    )

    return df.select(
        F.col("account_nbr").alias("key"),
        F.to_json(
            F.struct(
                F.col("trace_id").alias("trace_id"),
                F.date_format(F.current_timestamp(), "yyyy-MM-dd HH:mm:ss.SSS").alias(
                    "event_time"
                ),
                F.lit(source_system).alias("source_system"),
                F.lit(event_type).alias("event_type"),
                F.struct(
                    request_id_col.alias("requestId"),
                    F.lit(source_system).alias("reqSystem"),
                    check_result_col.alias("checkResult"),
                    F.struct(
                        F.lit(payer_bank_id).alias("PayerBankId"),
                        F.col("account_nbr").alias("PayerAcctId"),
                        F.lit(payer_cur_code).alias("PayerCurCode"),
                        F.col("reason").alias("Reason"),
                        F.lit(reason_code).alias("ReasonCode"),
                        F.lit(set_type).alias("SetType"),
                        F.lit(txn_cd).alias("txnCd"),
                    ).alias("reqBody"),
                ).alias("data"),
            )
        ).alias("value"),
    )
