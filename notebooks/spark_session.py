"""SparkSession commune : connexion au Master standalone + acces S3A a MinIO."""
from pyspark.sql import SparkSession

PACKAGES = ",".join([
    "org.apache.hadoop:hadoop-aws:3.3.4",          # meme version que le Hadoop de Spark 3.5
    "com.amazonaws:aws-java-sdk-bundle:1.12.262",
])


KAFKA = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3"
GRAPHFRAMES = "io.graphframes:graphframes-spark3_2.12:0.10.1"   # GraphFrames pour Spark 3.5 / Scala 2.12
DELTA = "io.delta:delta-spark_2.12:3.2.0"          # Delta Lake 3.2 = compatible Spark 3.5
DELTA_CONF = {
    "spark.sql.extensions": "io.delta.sql.DeltaSparkSessionExtension",
    "spark.sql.catalog.spark_catalog": "org.apache.spark.sql.delta.catalog.DeltaCatalog",
}


def get_spark(app_name="FastFood", master="spark://spark-master:7077", extra_packages=(), extra_conf=None):
    packages = ",".join([PACKAGES, *extra_packages])
    builder = SparkSession.builder
    for k, v in (extra_conf or {}).items():
        builder = builder.config(k, v)
    return (
        builder
        .appName(app_name)
        .master(master)
        .config("spark.jars.packages", packages)
        .config("spark.driver.host", "jupyter")
        .config("spark.driver.bindAddress", "0.0.0.0")
        .config("spark.executor.memory", "1g")
        .config("spark.executor.cores", "2")
        .config("spark.sql.shuffle.partitions", "8")
        # --- MinIO (S3A) ---
        .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
        .config("spark.hadoop.fs.s3a.access.key", "minioadmin")
        .config("spark.hadoop.fs.s3a.secret.key", "minioadmin123")
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
        .getOrCreate()
    )
