"""將 DataFrame 寫入 Kafka ，並以 JSON 格式傳送訊息"""

from pyspark.sql import DataFrame


def get_kafka_options(cfg: dict) -> dict:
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

    options = {
        # basic
        "kafka.bootstrap.servers": kafka_cfg["bootstrap_servers"],
        # security
        "kafka.security.protocol": "SASL_SSL",
        "kafka.sasl.mechanism": "OAUTHBEARER",
        # truststore (Kafka SSL)
        "kafka.ssl.truststore.location": "/opt/shared-jars/prod01-hadp-kafka-certs/kafka-bootstrap.crt",
        "kafka.ssl.truststore.type": "PEM",
        # oauth
        "kafka.sasl.jaas.config": jaas,
        "kafka.sasl.login.callback.handler.class": "io.strimzi.kafka.oauth.client.JaasClientOauthLoginCallbackHandler",
    }

    return options


def write_to_kafka(
    df: DataFrame,
    cfg,
    checkpoint_path: str,
    stream: bool = False,
) -> None:
    """
    將所有欄位序列化為 JSON，發送到 Kafka

    Parameters
    df                : DataFrame
    cfg
    checkpoint_path   : Kafka checkpoint 儲存路徑
    """
    options = get_kafka_options(cfg)

    writer = (
        (df.writeStream if stream else df.write)
        .format("kafka")
        .options(**options)
        .option("topic", cfg["kafka"]["topic_liveinference"])
    )

    return (
        writer.option("checkpointLocation", checkpoint_path).start()
        if stream
        else writer.save()
    )
