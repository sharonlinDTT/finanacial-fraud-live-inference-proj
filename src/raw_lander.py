"""
原始交易資料落地
功能：
1. 解析 Kafka value 中的 JSON
2. 將正確資料寫入 raw/ 與 parsed/
3. 將錯誤資料寫入 dlq/（Dead Letter Queue）
4. 每個 batch 輸出 Kafka 監控統計
"""

from pyspark.sql import functions as F
from pyspark.sql import DataFrame
from pyspark.sql.types import StructType, StructField, StringType
from src.txn_preprocessing import preprocess_stream_txn


def lowercase_columns(df):
    return df.toDF(*[c.lower() for c in df.columns])


def get_base_schema(schema):
    """
    Kafka value 最外層訊息結構:

    - trace_id: 追蹤 ID
    - source_system: 來源系統
    - event_type: 事件類型
    - event_time: 事件時間
    - data: 實際業務資料（由傳入 schema 決定）
    """

    return StructType(
        [
            StructField("trace_id", StringType()),
            StructField("source_system", StringType()),
            StructField("event_type", StringType()),
            StructField("event_time", StringType()),
            StructField("data", schema),
        ]
    )


def parse_and_land(
    raw_df: "DataFrame",
    topic,
    schema,
    epoch_id: int,
    raw_kafka_path: str,
    parsed_path: str,
    dlq_path: str,
    kafka_monitor_path: str,
    today: str,
) -> "DataFrame":
    """
    解析 Kafka 訊息並落地至 S3

    流程:
    1. 原始資料轉型 (raw)
    2. JSON 解析 (_parsed)
    3. 分流成功資料 (good) / 失敗資料 (bad)
    4. 輸出 Kafka offset 監控資訊 (monitor)

    回傳：
    成功解析的 DataFrame（good），並附加 Kafka metadata 欄位
    """

    raw = raw_df.select(
        F.col("key").cast("string"),
        F.col("value").cast("string"),
        F.col("topic").cast("string"),
        F.col("partition").cast("string"),
        F.col("offset").cast("string"),
        F.col("timestamp").cast("string"),
        F.col("timestampType").cast("string"),
        F.current_timestamp().alias("ingested_datetime"),
        F.lit(epoch_id).cast("long").alias("epoch_id"),
        F.lit(today).alias("as_of_date"),
    )

    parsed = raw_df.withColumn(
        "_parsed", F.from_json(F.col("value").cast("string"), get_base_schema(schema))
    ).withColumn(
        "_corrupt",
        F.when(F.col("_parsed").isNull(), F.col("value").cast("string")),
    )

    good = parsed.filter(F.col("_corrupt").isNull()).select(
        F.col("_parsed.trace_id"),
        F.col("_parsed.source_system"),
        F.col("_parsed.event_type"),
        F.col("_parsed.event_time"),
        F.col("_parsed.data.*"),
        F.col("offset").alias("kafka_offset"),
        F.col("partition").alias("kafka_partition"),
        F.col("timestamp").alias("kafka_timestamp"),
        F.current_timestamp().alias("ingested_datetime"),
        F.lit(epoch_id).cast("long").alias("epoch_id"),
        F.lit(today).alias("as_of_date"),
    )

    bad = parsed.filter(F.col("_corrupt").isNotNull()).select(
        F.col("_corrupt").alias("raw_value"),
        F.lit("JSON parse error").alias("error_msg"),
        F.col("offset").alias("kafka_offset"),
        F.col("partition").alias("kafka_partition"),
        F.col("timestamp").alias("kafka_timestamp"),
        F.current_timestamp().alias("ingested_datetime"),
        F.lit(epoch_id).cast("long").alias("epoch_id"),
        F.lit(today).alias("as_of_date"),
    )

    monitor = (
        raw.groupBy("partition")
        .agg(
            F.min("offset").alias("start_offset"),
            F.max("offset").alias("end_offset"),
            F.min("epoch_id").alias("epoch_id"),
            F.max("timestamp").alias("end_kafka_timestamp"),
            F.count("*").alias("row_count"),
        )
        .withColumn(
            "end_kafka_timestamp",
            F.to_timestamp("end_kafka_timestamp", "yyyy-MM-dd HH:mm:ss.SSS"),
        )
        .withColumn("topic", F.lit(topic))
        .withColumn("ingested_datetime", F.current_timestamp())
        .withColumn(
            "lag_ms",
            (
                (
                    F.current_timestamp().cast("double")
                    - F.col("end_kafka_timestamp").cast("double")
                )
                * 1000
            ).cast("long"),
        )
        .withColumn("as_of_date", F.lit(today))
    )

    # 欄位名稱轉小寫
    raw = lowercase_columns(raw)
    good = lowercase_columns(good)
    bad = lowercase_columns(bad)
    monitor = lowercase_columns(monitor)

    # 判斷交易是否成功與新增欄位 trans_datetime
    good = preprocess_stream_txn(good)

    raw.repartition(5).write.mode("append").partitionBy("as_of_date").parquet(
        raw_kafka_path
    )
    good.repartition(5).write.mode("append").partitionBy("as_of_date").parquet(
        parsed_path
    )
    if not bad.rdd.isEmpty():
        bad.repartition(5).write.mode("append").partitionBy("as_of_date").parquet(
            dlq_path
        )
    monitor.repartition(5).write.mode("append").partitionBy("as_of_date").parquet(
        kafka_monitor_path
    )

    return good
