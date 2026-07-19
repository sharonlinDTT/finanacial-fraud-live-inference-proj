"""
Kafka offset 查詢與裁切工具，供 pipeline_runner.py 使用
"""

import json
import logging
import time
from typing import Callable
from pyspark.sql import SparkSession

logger = logging.getLogger(__name__)


def build_admin_client(spark: SparkSession, cfg: dict):
    kafka_cfg = cfg["kafka"]

    jaas = (
        "org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginModule required "
        'oauth.client.id="kubeflow-oidc-authservice" '
        f'oauth.password.grant.username="{kafka_cfg["username"]}" '
        f'oauth.password.grant.password="{kafka_cfg["password"]}" '
        f'oauth.username="{kafka_cfg["username"]}" '
        f'oauth.password="{kafka_cfg["password"]}" '
        'oauth.token.endpoint.uri="https://hadp.keycloak.ctbcbank.com/realms/kubeflow/protocol/openid-connect/token" '
        'oauth.ssl.truststore.location="/opt/shared-jars/prod01-hadp-kafka-certs/keycloak.crt" '
        'oauth.ssl.truststore.type="PEM";'
    )

    props = {
        "bootstrap.servers": kafka_cfg["bootstrap_servers"],
        "security.protocol": "SASL_SSL",
        "sasl.mechanism": "OAUTHBEARER",
        "ssl.truststore.location": "/opt/shared-jars/prod01-hadp-kafka-certs/kafka-bootstrap.crt",
        "ssl.truststore.type": "PEM",
        "sasl.jaas.config": jaas,
        "sasl.login.callback.handler.class": (
            "io.strimzi.kafka.oauth.client.JaasClientOauthLoginCallbackHandler"
        ),
    }

    jvm = spark.sparkContext._jvm

    java_props = jvm.java.util.Properties()

    for k, v in props.items():
        java_props.put(k, v)

    return jvm.org.apache.kafka.clients.admin.AdminClient.create(java_props)


def list_partitions(
    spark: SparkSession,
    cfg: dict,
    topic: str,
) -> list[int]:

    admin = build_admin_client(spark, cfg)

    try:
        topic_desc = admin.describeTopics([topic]).allTopicNames().get()

        partitions = topic_desc.get(topic).partitions()

        return sorted([p.partition() for p in partitions])

    finally:
        admin.close()


def get_latest_offsets(
    spark: SparkSession,
    cfg: dict,
    topic: str,
) -> dict[int, int]:

    admin = build_admin_client(spark, cfg)

    try:
        jvm = spark.sparkContext._jvm

        partitions = list_partitions(
            spark,
            cfg,
            topic,
        )

        req = jvm.java.util.HashMap()

        for p in partitions:
            tp = jvm.org.apache.kafka.common.TopicPartition(
                topic,
                p,
            )

            req.put(
                tp,
                jvm.org.apache.kafka.clients.admin.OffsetSpec.latest(),
            )

        result = admin.listOffsets(req).all().get()

        offsets = {}

        iterator = result.entrySet().iterator()

        while iterator.hasNext():
            entry = iterator.next()

            tp = entry.getKey()
            info = entry.getValue()

            offsets[tp.partition()] = info.offset()

        return offsets

    finally:
        admin.close()


def get_offsets_for_timestamp(
    spark: SparkSession,
    cfg: dict,
    topic: str,
    ts_ms: int,
) -> dict[int, int]:
    """
    給定一個時間點，回傳該時間點後，第一筆訊息對應的 offset（每個 partition 各自查）
    若該 partition 在這個時間點後沒有任何訊息（已經追到最新），回傳該 partition 目前的 latest offset，避免
    誤判成從頭開始

    供 --start-time 手動指定起始點時使用，換算成明確 offset 後即可比照
    正常 cursor 流程處理
    """

    admin = build_admin_client(spark, cfg)

    try:
        jvm = spark.sparkContext._jvm

        partitions = list_partitions(
            spark,
            cfg,
            topic,
        )

        req = jvm.java.util.HashMap()

        for p in partitions:
            tp = jvm.org.apache.kafka.common.TopicPartition(
                topic,
                p,
            )

            req.put(
                tp,
                jvm.org.apache.kafka.clients.admin.OffsetSpec.forTimestamp(ts_ms),
            )

        result = admin.listOffsets(req).all().get()

        offsets = {}

        iterator = result.entrySet().iterator()

        while iterator.hasNext():
            entry = iterator.next()

            tp = entry.getKey()
            info = entry.getValue()

            offset = info.offset()

            if offset < 0:
                latest_req = jvm.java.util.HashMap()

                latest_req.put(
                    tp,
                    jvm.org.apache.kafka.clients.admin.OffsetSpec.latest(),
                )

                latest_result = admin.listOffsets(latest_req).all().get()

                latest_info = latest_result.get(tp)

                offsets[tp.partition()] = latest_info.offset()

            else:
                offsets[tp.partition()] = offset

        return offsets

    finally:
        admin.close()


def offsets_to_spark_json(
    topic: str,
    offsets: dict[int, int],
) -> str:
    """把 {partition: offset} 轉成 Spark kafka source 的
    startingOffsets/endingOffsets 選項所需的 JSON 字串格式"""
    return json.dumps({topic: {str(p): offset for p, offset in offsets.items()}})


def cap_ending_offsets(
    starting_offsets: dict[int, int],
    latest_offsets: dict[int, int],
    max_records_per_cycle: int,
) -> tuple[dict[int, int], int]:
    """
    依 max_records_per_cycle 決定這一輪實際要讀到哪個 offset（ending_offsets）
    回傳 (ending_offsets, remaining_backlog_count)
    """
    partitions = sorted(latest_offsets.keys())

    availability: dict[int, int] = {}
    for p in partitions:
        start = starting_offsets.get(p, latest_offsets[p])
        availability[p] = max(0, latest_offsets[p] - start)
    total_available = sum(availability.values())

    if max_records_per_cycle <= 0 or total_available <= max_records_per_cycle:
        ending_offsets = dict(latest_offsets)
        return ending_offsets, 0

    ending_offsets = {}
    for p in partitions:
        start = starting_offsets.get(p, latest_offsets[p])
        share = (
            int(max_records_per_cycle * (availability[p] / total_available))
            if total_available
            else 0
        )
        ending_offsets[p] = min(latest_offsets[p], start + share)

    remaining = sum(latest_offsets[p] - ending_offsets[p] for p in partitions)
    logger.warning(
        "cap_ending_offsets: total_available=%d > max_records_per_cycle=%d — "
        "capping this cycle, remaining backlog=%d",
        total_available,
        max_records_per_cycle,
        remaining,
    )
    return ending_offsets, remaining
