"""
Housekeeping Job

定期刪除 batch, stream features
"""

import logging
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))

from src.s3_utils import get_s3_client
from src.config import load_config, s3_path
from src.housekeeping import (
    get_as_of_date_lists,
    get_partitions_to_delete,
    delete_partition,
    dir_acct_as_of_date,
    dir_as_of_date,
    get_acct_as_of_date_lists,
)
from src.spark_session import create_spark_from_config

logger = logging.getLogger(__name__)


def run_batch_job(cfg: dict):
    s3 = get_s3_client(cfg)

    s3_cfg = cfg["s3"]
    paths = s3_cfg["paths"]
    bucket = s3_cfg["buckets"]["coe-temp-ml"]
    batch_feature_acct_path = s3_path(cfg, paths["batch_features_acct_list"])
    stream_feature_acct_path = s3_path(cfg, paths["dirty_accounts"])
    batch_feature_path = s3_path(cfg, paths["batch_features"])
    stream_feature_path = s3_path(cfg, paths["realtime_features"])

    spark = create_spark_from_config("HouseKeepingJob", cfg)

    batch = get_as_of_date_lists(spark, batch_feature_acct_path)
    stream = get_as_of_date_lists(spark, stream_feature_acct_path)

    batch_del_dates, stream_del_dates = get_partitions_to_delete(
        batch,
        stream,
    )
    delete_partition(
        s3,
        bucket,
        dir_as_of_date(
            batch_feature_acct_path,
            batch_del_dates,
        ),
    )
    logger.info("batch_feature_dates_deleted results: %s", len(batch_del_dates))

    delete_partition(
        s3,
        bucket,
        dir_as_of_date(
            stream_feature_acct_path,
            stream_del_dates,
        ),
    )
    logger.info("stream_feature_dates_deleted results: %s", len(stream_del_dates))


    batch_del_partitions = get_acct_as_of_date_lists(
        spark,
        batch_feature_path,
        batch_del_dates,
    )

    stream_del_partitions = get_acct_as_of_date_lists(
        spark,
        stream_feature_path,
        stream_del_dates,
    )

    delete_partition(
        s3,
        bucket,
        dir_acct_as_of_date(
            batch_feature_path,
            batch_del_partitions,
        ),
    )
    logger.info(
        "batch_feature_partitions_deleted results: %s", len(batch_del_partitions)
    )

    delete_partition(
        s3,
        bucket,
        dir_acct_as_of_date(
            stream_feature_path,
            stream_del_partitions,
        ),
    )

    logger.info(
        "stream_feature_partitions_deleted results: %s", len(stream_del_partitions)
    )

    spark.stop()


if __name__ == "__main__":
    cfg = load_config()
    run_batch_job(cfg)
