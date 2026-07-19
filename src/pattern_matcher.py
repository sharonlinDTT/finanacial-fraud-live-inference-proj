"""從 YAML 載入 pattern 設定，並套用到 feature DataFrame"""

from pathlib import Path
from typing import Any

import yaml
import re
import boto3

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import StringType

_OPERATORS = {
    "gt": lambda col, v: col > v,
    "gte": lambda col, v: col >= v,
    "lt": lambda col, v: col < v,
    "lte": lambda col, v: col <= v,
    "eq": lambda col, v: col == v,
    "in": lambda col, v: col.isin(v),
}


def load_pattern_config(path: str | Path) -> dict:
    """從本地或 S3 載入 pattern_config.yaml"""
    path = str(path)

    if path.startswith("s3a://"):
        m = re.match(r"s3[a]?://([^/]+)/(.+)", path)
        bucket, key = m.group(1), m.group(2)

        s3 = boto3.client("s3")
        obj = s3.get_object(Bucket=bucket, Key=key)

        return yaml.safe_load(obj["Body"].read())

    with open(path) as f:
        return yaml.safe_load(f)


def _build_pattern_condition(conditions: dict[str, Any]):
    """將單一 pattern 的條件轉成 Spark Column 條件式"""
    expr = None

    for feature_name, ops in conditions.items():
        col = F.col(feature_name)

        for op, value in ops.items():
            if op not in _OPERATORS:
                raise ValueError(f"未知的運算子 '{op}'")

            cond = _OPERATORS[op](col, value)

            # 多條件用 AND 串起來
            expr = cond if expr is None else (expr & cond)

    return expr


def apply_patterns(features_df: DataFrame, config: dict) -> DataFrame:
    """
    對 features_df 套用 pattern，並新增以下欄位：

    - matched_patterns : 符合的 pattern 名稱（JSON array）
    - is_matched       : 是否有任一 pattern 命中
    - pattern_version  : pattern 設定版本
    """

    patterns = config.get("patterns", [])
    pattern_version = config.get("version", "unknown")

    if not patterns:
        return (
            features_df.withColumn("matched_patterns", F.lit("[]"))
            .withColumn("is_matched", F.lit(False))
            .withColumn("pattern_version", F.lit(pattern_version))
        )

    # 產生暫時欄位
    reason_cols = []

    for idx, p in enumerate(patterns):
        reason = p["reason"]
        cond = _build_pattern_condition(p.get("conditions", {}))

        col_name = f"reason_{idx}"

        reason_cols.append(
            F.when(cond, F.lit(reason))
            .otherwise(F.lit(None).cast(StringType()))
            .alias(col_name)
        )

    df = features_df.select("*", *reason_cols)

    reason_names = [f"reason_{i}" for i in range(len(patterns))]

    # 移除 null
    matched_reasons = F.expr(
        "filter(array(" + ", ".join(reason_names) + "), x -> x is not null)"
    )

    df = (
        df.withColumn("matched_reasons", F.to_json(matched_reasons))
        .withColumn("is_matched", (F.size(matched_reasons) > 0).cast("int"))
        .withColumn("pattern_version", F.lit(pattern_version))
        .drop(*reason_names)
    )

    return df
