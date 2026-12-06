# Partie 5 - Verifications batch : Gold Delta + historique, preuve sans perte ni doublon
import os
from pyspark.sql import functions as F
from spark_session import get_spark, KAFKA, DELTA, DELTA_CONF

BASE = os.getenv("LAKE", "s3a://lake")
spark = get_spark("FastFood-Partie5-Verif", os.getenv("SPARK_MASTER", "spark://spark-master:7077"),
                  extra_packages=[KAFKA, DELTA], extra_conf=DELTA_CONF)
spark.sparkContext.setLogLevel("WARN")

# 5. Table Delta Gold relue en batch + historique
gold = spark.read.format("delta").load(f"{BASE}/gold/kpi_city_10min/")
print("=== Gold : KPI par ville et fenetre de 10 min ===")
gold.orderBy("window_start", "city").show(40, truncate=False)
print("=== DESCRIBE HISTORY (Delta) ===")
spark.sql(f"DESCRIBE HISTORY delta.`{BASE}/gold/kpi_city_10min/`") \
     .select("version", "timestamp", "operation", "operationMetrics").show(20, truncate=60)

# 6. Preuve : pas de doublon dans Silver, pas de perte par rapport a Kafka
silver = spark.read.parquet(f"{BASE}/silver/orders_clean/")
n_silver = silver.count()
n_silver_distinct = silver.select("order_id", "status").distinct().count()

kafka = (spark.read.format("kafka").option("kafka.bootstrap.servers", "kafka:9092")
         .option("subscribe", "orders").option("startingOffsets", "earliest")
         .option("endingOffsets", "latest").load())
schema = "order_id STRING, status STRING"
k = kafka.select(F.from_json(F.col("value").cast("string"), schema).alias("o")).select("o.*")
n_kafka = k.count()
n_kafka_distinct = k.distinct().count()

print("=== Comptages ===")
print(f"Kafka  : {n_kafka} messages, {n_kafka_distinct} (order_id, status) distincts "
      f"-> {n_kafka - n_kafka_distinct} doublons injectes par le producteur")
print(f"Silver : {n_silver} lignes, {n_silver_distinct} distinctes "
      f"-> {n_silver - n_silver_distinct} doublon(s) dans Silver")
print(f"Ecart Kafka distinct - Silver : {n_kafka_distinct - n_silver_distinct} "
      "(evenements trop en retard rejetes par le watermark, ou pas encore traites)")
print("Offsets Kafka par partition (fin du topic) :")
kafka.groupBy("partition").agg(F.max("offset").alias("dernier_offset")).orderBy("partition").show()
spark.stop()
