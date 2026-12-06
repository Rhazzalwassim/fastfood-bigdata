# Partie 4 - Structured Streaming depuis Kafka
# Prerequis : producer.py --mode kafka --rate 20 tourne dans un autre terminal
import json, os, time
from pyspark.sql import functions as F
from pyspark.sql.types import (StructType, StructField, StringType, DoubleType,
                               IntegerType, TimestampType)
from spark_session import get_spark, KAFKA

BASE = os.getenv("LAKE", "s3a://lake")
TRIGGER = "10 seconds"                      # micro-batch toutes les 10 s
spark = get_spark("FastFood-Partie4-Streaming",
                  os.getenv("SPARK_MASTER", "spark://spark-master:7077"),
                  extra_packages=[KAFKA])
spark.sparkContext.setLogLevel("WARN")

# Meme schema que la Partie 3
order_schema = StructType([
    StructField("order_id", StringType()),
    StructField("restaurant_id", StringType()),
    StructField("customer_id", StringType()),
    StructField("city", StringType()),
    StructField("status", StringType()),
    StructField("amount_mad", DoubleType()),
    StructField("items_count", IntegerType()),
    StructField("distance_km", DoubleType()),
    StructField("courier_id", StringType()),
    StructField("event_time", TimestampType()),
])

# 1. Lecture du topic Kafka "orders"
if os.getenv("TEST_DIR"):                   # (test local sans Kafka)
    kafka_raw = spark.readStream.text(os.environ["TEST_DIR"]) \
        .withColumn("partition", F.lit(0)).withColumn("offset", F.lit(0)) \
        .withColumn("kafka_ts", F.current_timestamp())
else:
    kafka_raw = (spark.readStream.format("kafka")
                 .option("kafka.bootstrap.servers", "kafka:9092")
                 .option("subscribe", "orders")
                 .option("startingOffsets", "earliest")
                 .load()
                 .selectExpr("CAST(value AS STRING) AS value", "partition", "offset",
                             "timestamp AS kafka_ts"))

# 2. value (JSON) -> colonnes typees avec from_json
orders = (kafka_raw
          .withColumn("o", F.from_json("value", order_schema))
          .select("o.*", "partition", "offset", "kafka_ts"))

# 3. Sink console du flux brut (append)
q_console = (orders.writeStream.queryName("q1_flux_brut")
             .format("console").outputMode("append")
             .option("truncate", False).option("numRows", 5)
             .trigger(processingTime=TRIGGER).start())

# 4. Flux brut JSON -> Bronze (checkpoint dedie)
q_bronze = (kafka_raw.select("value").writeStream.queryName("q2_bronze")
            .format("text")                 # une ligne = le JSON brut lu dans Kafka
            .option("path", f"{BASE}/bronze/orders_raw/")
            .option("checkpointLocation", f"{BASE}/checkpoints/bronze_orders_raw/")
            .outputMode("append")
            .trigger(processingTime=TRIGGER).start())

# 5. Nombre de commandes par ville et statut (complete)
q_counts = (orders.groupBy("city", "status").count().orderBy("city", "status")
            .writeStream.queryName("q3_ville_statut")
            .format("console").outputMode("complete")
            .option("truncate", False).option("numRows", 50)
            .trigger(processingTime=TRIGGER).start())

# 6. Watermark de 10 minutes sur event_time (fenetres de 5 min par ville)
q_wm = (orders.withWatermark("event_time", "10 minutes")
        .groupBy(F.window("event_time", "5 minutes"), "city").count()
        .writeStream.queryName("q4_watermark")
        .format("console").outputMode("update")
        .option("truncate", False).option("numRows", 20)
        .trigger(processingTime=TRIGGER).start())

# Suivi : watermark courant + evenements ignores car trop en retard
print("\nRequetes lancees. Ctrl+C pour arreter.\n")
try:
    while True:
        time.sleep(30)
        p = q_wm.lastProgress
        if p:
            ops = p.get("stateOperators") or [{}]
            print(f"\n>>> [WATERMARK] batch={p['batchId']} "
                  f"watermark={p['eventTime'].get('watermark')} "
                  f"max_event_time={p['eventTime'].get('max')} "
                  f"lignes_ignorees_en_retard={ops[0].get('numRowsDroppedByWatermark')}\n")
        if os.getenv("DURATION") and time.time() - spark.sparkContext.startTime / 1000 > int(os.environ["DURATION"]):
            break
except KeyboardInterrupt:
    pass
for q in spark.streams.active:
    q.stop()
print("Requetes arretees.")
spark.stop()
