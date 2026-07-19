from pyspark.sql import SparkSession, DataFrame


def get_kafka_options(cfg: dict, topic: str, starting_offsets: str = None) -> dict:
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
        "subscribe": topic,
        "kafka.group.id": kafka_cfg["group_id"],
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

    if starting_offsets:
        options["startingOffsets"] = starting_offsets

    return options


def read_kafka_df(
    spark: SparkSession,
    topic: str,
    cfg: dict,
    stream: bool = False,
    starting_offsets: str | None = None,
) -> DataFrame:
    if starting_offsets is None:
        starting_offsets = "latest" if stream else "earliest"

    options = get_kafka_options(cfg, topic=topic, starting_offsets=starting_offsets)

    reader = spark.readStream if stream else spark.read
    df = reader.format("kafka").options(**options)

    if stream:
        df = df.option("failOnDataLoss", "false").option(
            "maxOffsetsPerTrigger", cfg["spark"]["trigger_interval"]
        )

    return df.load()


def read_kafka_by_offset(
    spark: SparkSession,
    cfg: dict,
    topic: str,
    starting_offsets_json: str,
    ending_offsets_json: str,
) -> DataFrame:
    """

    Parameters
    ----------
    spark                  : SparkSession
    topic                  : topic
    starting_offsets_json  : Spark Kafka batch source 的 startingOffsets 選項
                             需要的 JSON 字串，由
                             src/kafka_offsets.offsets_to_spark_json() 產生
    ending_offsets_json    : 同上，endingOffsets 選項
    """
    options = get_kafka_options(cfg, topic=topic, starting_offsets=None)

    return (
        spark.read.format("kafka")
        .options(**options)
        .option("startingOffsets", starting_offsets_json)
        .option("endingOffsets", ending_offsets_json)
        .load()
    )
