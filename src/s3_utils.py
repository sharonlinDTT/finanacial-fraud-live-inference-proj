import logging
import boto3
import botocore

from concurrent.futures import ThreadPoolExecutor, as_completed

logger = logging.getLogger(__name__)


def get_s3_client(cfg: dict):
    s3 = cfg["s3"]
    return boto3.client(
        "s3",
        endpoint_url=s3["endpoint_url"],
        aws_access_key_id=s3["aws_access_key_id"],
        aws_secret_access_key=s3["aws_secret_access_key"],
        verify=False,
        config=botocore.config.Config(max_pool_connections=20),
    )


def parse_s3_path(path):
    path = path.replace("s3a://", "")
    bucket, key = path.split("/", 1)
    return bucket, key


def path_exists(s3, bucket, prefix):
    resp = s3.list_objects_v2(Bucket=bucket, Prefix=prefix, MaxKeys=1)
    return "Contents" in resp


def gen_valid_s3_paths(
    dirty_acct_df,
    base_path: str,
    s3,
    max_collect: int,
    thread_executor: int,
    acct_col: str = "account_nbr",
):
    """
    根據 dirty_acct_df 生成 S3 paths，並過濾存在的路徑
    """
    # 取得帳號: 超過 max_collect 跳過
    accts = []
    for i, r in enumerate(dirty_acct_df.toLocalIterator()):
        if i >= max_collect:
            break
        acct = r[acct_col]
        if acct:
            accts.append(acct)

    # 組所有 path
    all_paths = [f"{base_path}/{acct_col}={acct}/" for acct in accts]

    valid_paths = []
    invalid_paths = []

    with ThreadPoolExecutor(max_workers=thread_executor) as executor:
        future_map = {
            executor.submit(path_exists, s3, *parse_s3_path(p)): p for p in all_paths
        }

        for future in as_completed(future_map):
            p = future_map[future]
            try:
                exists = future.result()
                if exists:
                    valid_paths.append(p)
                else:
                    invalid_paths.append(p)
            except Exception as e:
                logger.error(f"check failed: {p}, error: {e}")
                invalid_paths.append(p)

    return valid_paths


def read_partitioned_s3_parquet(
    spark,
    base_path: str,
    path_list: list[str],
):
    """
    從 S3 讀取 Parquet 檔案（支援多個 partition 路徑）

    Parameters
        spark : SparkSession
        table_name : str
        path_list : list[str]，要讀取的 S3 路徑清單
    """
    return spark.read.option("basePath", base_path).parquet(*path_list)
