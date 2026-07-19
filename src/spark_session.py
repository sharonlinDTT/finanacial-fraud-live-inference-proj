"""建立 SparkSession，包含 S3 與 Kafka 連線設定"""

import os
import logging
import time

from pathlib import Path
from pyspark.sql import SparkSession

logger = logging.getLogger(__name__)

PROJECT_ROOT = "/home/jovyan"
JAVA_HOME = "/usr/lib/jvm/java-21-openjdk-amd64"

JARS = [
    "/opt/shared-jars/kafka-clients-3.9.0.jar",
    os.path.join(PROJECT_ROOT, "commons-pool2-2.12.1.jar"),
    "/opt/spark/jars/spark-sql-kafka-0-10_2.13-4.1.1.jar",
    "/opt/spark/jars/spark-token-provider-kafka-0-10_2.13-4.1.1.jar",
    "/opt/shared-jars/kafka-oauth-client-0.13.0.jar",
    "/opt/shared-jars/kafka-oauth-common-0.13.0.jar",
    "/opt/shared-jars/nimbus-jose-jwt-9.37.4.jar",
    "/opt/spark/jars/bundle-2.29.52.jar",
    "/opt/spark/jars/hadoop-aws-3.4.1.jar",
    "/opt/spark/jars/hadoop-client-api-3.4.2.jar",
    "/opt/spark/jars/hadoop-client-runtime-3.4.2.jar",
    "/opt/spark/jars/parquet-hadoop-1.16.0.jar",
]


def setup_java():
    os.environ["JAVA_HOME"] = JAVA_HOME
    os.environ["PATH"] = f"{JAVA_HOME}/bin:{os.environ['PATH']}"

    print("JAVA_HOME =", os.environ["JAVA_HOME"])


def setup_pyspark_python():
    os.environ["PYSPARK_PYTHON"] = "/opt/conda/envs/py314/bin/python3"
    os.environ["PYSPARK_DRIVER_PYTHON"] = "/opt/conda/envs/py314/bin/python3"

    print(os.environ.get("PYSPARK_PYTHON"))
    print(os.environ.get("PYSPARK_DRIVER_PYTHON"))


def validate_jars():
    missing = [jar for jar in JARS if not Path(jar).exists()]

    if missing:
        raise FileNotFoundError("Missing jars:\n" + "\n".join(missing))


def create_spark(
    app_name: str = "Kafka",
    s3_endpoint: str = "",
    s3_access_key: str = "",
    s3_secret_key: str = "",
    extra_configs: dict | None = None,
) -> SparkSession:

    setup_java()
    validate_jars()
    setup_pyspark_python()

    builder = (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config(
            "spark.jars",
            ",".join(JARS),
        )
        .config("spark.driver.extraClassPath", ":".join(JARS))
        .config("spark.executor.extraClassPath", ":".join(JARS))
        .config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
        )
        .config("spark.hadoop.fs.s3a.access.key", s3_access_key)
        .config("spark.hadoop.fs.s3a.secret.key", s3_secret_key)
        .config(
            "spark.hadoop.fs.s3a.impl",
            "org.apache.hadoop.fs.s3a.S3AFileSystem",
        )
        .config(
            "spark.hadoop.fs.s3a.endpoint",
            s3_endpoint,
        )
        .config("spark.driver.maxResultSize", "32g")
        .config("spark.driver.memory", "60g")
        .config("spark.driver.cores", "9")
        .config("spark.sql.broadcastTimeout", "30000")
        .config("spark.kryoserializer.buffer.max", "128m")
        .config(
            "spark.hadoop.dfs.client.block.write.replace-datanode-on-failure.best-effort",
            "true",
        )
        .config(
            "spark.hadoop.dfs.client.block.write.locateFollowingBlock.retries",
            "20",
        )
        .config("spark.dynamicAllocation.enabled", "false")
        .config("spark.sql.sources.partitionColumnTypeInference.enabled", "false")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.sql.hive.caseSensitiveInferenceMode", "INFER_ONLY")
        .config("spark.sql.execution.arrow.pyspark.enabled", "true")
        .config("spark.sql.session.timeZone", "Asia/Taipei")
        .config("spark.hadoop.io.nativeio.enabled", "false")
        .config(
            "spark.driver.extraJavaOptions",
            "-Dlog4j.logger.io.strimzi.kafka.oauth=DEBUG "
            "-Dhadoop.io.nativeio.enabled=false",
        )
        .config(
            "spark.executor.extraJavaOptions",
            "-Dhadoop.io.nativeio.enabled=false",
        )
        .config(
            "spark.ui.showConsoleProgress",
            "false",
        )
        .enableHiveSupport()
    )

    if extra_configs:
        for k, v in extra_configs.items():
            builder = builder.config(k, v)

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("INFO")

    return spark


def create_spark_from_config(app_name: str, cfg: dict, **kwargs) -> SparkSession:
    s3 = cfg.get("s3", {})
    return create_spark(
        app_name=app_name,
        s3_endpoint=s3.get("endpoint_url", ""),
        s3_access_key=s3.get("aws_access_key_id", ""),
        s3_secret_key=s3.get("aws_secret_access_key", ""),
        **kwargs,
    )


def await_termination_with_retries(
    query,
    job_name: str,
    max_retries: int = 5,
    backoff_seconds: int = 30,
) -> None:
    """
    等待 streaming query 結束，中途失敗就重試，重試次數用完就 raise

    Parameters
    ----------
    query   : Spark streaming query（會呼叫 query.awaitTermination()）
    job_name: 只用在 log / 例外訊息裡，如 "RawLanderJob"
    max_retries    : 最多重試幾次
    backoff_seconds: 退避基準秒數
    """
    retries = 0
    while retries < max_retries:
        try:
            query.awaitTermination()
            return
        except Exception as e:
            retries += 1
            logger.error("%s failed (%d/%d): %s", job_name, retries, max_retries, e)
            time.sleep(backoff_seconds * retries)

    raise RuntimeError(f"{job_name} exceeded max retries")
