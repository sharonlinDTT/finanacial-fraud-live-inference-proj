"""Load app_config.yaml and expose a typed config object."""

import os
from pathlib import Path
from datetime import datetime
from zoneinfo import ZoneInfo

import yaml

_DEFAULT_PATH = Path(__file__).parent.parent / "config" / "app_config.yaml"


def load_config(path: str | Path | None = None) -> dict:
    """讀取 YAML 設定檔"""
    config_path = path or os.environ.get("APP_CONFIG_PATH", _DEFAULT_PATH)
    with open(config_path) as f:
        return yaml.safe_load(f)


def s3_path(cfg: dict, *parts: str, bucket: str = None) -> str:
    """
    根據 config 與多段路徑組合出 s3a:// URI

    parameters:
        cfg (dict): config
        *parts (str): 路徑段
        bucket (str, optional): bucket key（對應 cfg["s3"]["buckets"]）
    """
    buckets = cfg["s3"]["buckets"]
    default_bucket = buckets.get("coe-temp-ml")

    bucket_key = bucket or default_bucket
    bucket_name = buckets.get(bucket_key)

    if not bucket_name:
        raise ValueError(f"Invalid bucket: {bucket_key}")

    db_name = bucket_name.replace("-", "_")

    joined = "/".join(p.strip("/") for p in parts if p)

    if "checkpoints" in joined:
        return f"s3a://{bucket_name}/{joined}"

    return f"s3a://{bucket_name}/{db_name}.db/{joined}"


def get_max_records_per_cycle(cfg: dict) -> int:
    return int(cfg.get("spark", {}).get("max_records_per_cycle", 0) or 0)


def now_tw() -> datetime:
    return datetime.now(ZoneInfo("Asia/Taipei"))
