import logging
from typing import List
from collections import defaultdict
from datetime import datetime
from urllib.parse import urlparse

from pyspark.sql import Row
from pyspark.sql import functions as F

logger = logging.getLogger(__name__)


def parse_s3_uri(uri):
    parsed = urlparse(uri)
    return parsed.netloc, parsed.path.lstrip("/")


def get_as_of_date_lists(spark, path) -> List[Row]:
    """取出路徑下的partitions as_of_date 清單"""
    df = spark.read.parquet(path)
    return [r.as_of_date for r in df.select("as_of_date").distinct().collect()]


def get_acct_as_of_date_lists(spark, path, as_of_dates: List[str]) -> List[Row]:
    """根據 as_of_date 清單取得 trnsfr_out_acct_no/as_of_date partitions"""
    if not as_of_dates:
        return []

    df = spark.read.parquet(path)
    return [
        df.filter(F.col("as_of_date").isin(as_of_dates))
        .select("trnsfr_out_acct_no", "as_of_date")
        .distinct()
        .collect()
    ]


def dir_as_of_date(base_path, partition_list: List[Row]):
    return [f"{base_path}/as_of_date={partition}/" for partition in partition_list]


def dir_acct_as_of_date(base_path, partition_list: List[Row]):
    return [
        f"{base_path}/trnsfr_out_acct_no={row.trnsfr_out_acct_no}/as_of_date={row.as_of_date}/"
        for row in partition_list
    ]


def get_partitions_to_delete(batch_partitions, stream_partitions, retain_days=30):
    """比對 batch_partitions 和 stream_partitions，回傳待刪除的 partitions

    規則:
    1.有重複: 優先刪除stream_partitions
    2.刪除兩邊超過 retain_days 的 partitions
    """
    partition_sources = defaultdict(list)

    for p in batch_partitions:
        partition_sources[p].append("batch")

    for p in stream_partitions:
        partition_sources[p].append("stream")

    # 所有日期去重後排序
    all_dates = sorted(
        partition_sources.keys(), key=lambda x: datetime.strptime(x, "%Y-%m-%d")
    )

    if len(all_dates) <= retain_days:
        return [], []

    dates_to_remove = all_dates[: len(all_dates) - retain_days]

    batch_delete = []
    stream_delete = []

    for dt in dates_to_remove:
        sources = partition_sources[dt]

        # 重複日期優先刪 stream
        if "stream" in sources:
            stream_delete.append(dt)
        else:
            batch_delete.append(dt)

    return batch_delete, stream_delete


def delete_partition(
    s3,
    bucket,
    prefixes: List[str],
):
    """依照 prefix 路徑刪除 s3"""
    for prefix in prefixes:
        try:

            parsed = urlparse(prefix)

            actual_prefix = (
                parsed.path.lstrip("/") if parsed.scheme in ("s3", "s3a") else prefix
            )

            response = s3.list_objects_v2(
                Bucket=bucket,
                Prefix=actual_prefix,
            )
            objects = response.get("Contents", [])

            if not objects:
                logger.warning(
                    "S3 partition not found. bucket=%s prefix=%s",
                    bucket,
                    prefix,
                )
                continue

            for obj in objects:
                s3.delete_object(
                    Bucket=bucket,
                    Key=obj["Key"],
                )

            logger.info(
                "Deleted S3 partition. bucket=%s prefix=%s object_count=%d",
                bucket,
                prefix,
                len(objects),
            )

        except Exception as exc:
            logger.error(
                "Failed to delete S3 partition. bucket=%s prefix=%s error=%s",
                bucket,
                prefix,
                exc,
                exc_info=True,
            )
