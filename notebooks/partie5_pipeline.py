# Partie 5 - Pipeline de production Spark-Kafka (Bronze -> Silver -> Gold)
#   Q1 silver   : Kafka -> parse -> watermark + dedoublonnage -> jointure restaurants -> Parquet Silver
#   Q2 gold     : Silver (stream) -> fenetre tumbling 10 min -> Delta Lake Gold (MERGE idempotent)
#   Q3 sliding  : Silver (stream) -> fenetre 10 min glissant 5 min -> taux d'annulation (console)
#   Q4 session  : Silver (stream) -> session_window 5 min par livreur -> duree (console)
import os, time
from pyspark.sql import functions as F
from pyspark.sql.types import (StructType, StructField, StringType, DoubleType,
                               IntegerType, TimestampType, DateType)
from spark_session import get_spark, KAFKA, DELTA, DELTA_CONF

BASE = os.getenv("LAKE", "s3a://lake")
SILVER = f"{BASE}/silver/orders_clean/"
GOLD = f"{BASE}/gold/kpi_city_10min/"
CKPT = f"{BASE}/checkpoints"
TRIGGER = "20 seconds"

spark = get_spark("FastFood-Partie5-Pipeline",
                  os.getenv("SPARK_MASTER", "spark://spark-master:7077"),
                  extra_packages=[KAFKA, DELTA], extra_conf=DELTA_CONF)
spark.sparkContext.setLogLevel("WARN")

order_schema = StructType([
    StructField("order_id", StringType()), StructField("restaurant_id", StringType()),
    StructField("customer_id", StringType()), StructField("city", StringType()),
    StructField("status", StringType()), StructField("amount_mad", DoubleType()),
    StructField("items_count", IntegerType()), StructField("distance_km", DoubleType()),
    StructField("courier_id", StringType()), StructField("event_time", TimestampType()),
])
restaurant_schema = StructType([
    StructField("restaurant_id", StringType()), StructField("name", StringType()),
    StructField("city", StringType()), StructField("category", StringType()),
    StructField("latitude", DoubleType()), StructField("longitude", DoubleType()),
])

# ---------------------------------------------------------------- Q1 : SILVER
if os.getenv("TEST_DIR"):                                   # test local sans Kafka
    raw = spark.readStream.text(os.environ["TEST_DIR"])
else:
    raw = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", "kafka:9092")
           .option("subscribe", "orders")
           .option("startingOffsets", "earliest")
           .option("maxOffsetsPerTrigger", 5000)            # limite la taille d'un micro-batch
           .option("kafka.group.id", "fastfood-pipeline")   # nom visible dans kafka-consumer-groups
           .load()
           .selectExpr("CAST(value AS STRING) AS value"))

orders = raw.select(F.from_json("value", order_schema).alias("o")).select("o.*") \
            .filter(F.col("order_id").isNotNull())

# 1. Dedoublonnage borne par le watermark (les doublons ont meme order_id + status)
dedup = (orders.withWatermark("event_time", "10 minutes")
               .dropDuplicates(["order_id", "status"]))
# NB : sans event_time dans les cles, l'etat grossit indefiniment ; en production on utiliserait
#      dropDuplicatesWithinWatermark(["order_id","status"]) (Spark >= 3.5) qui purge l'etat.

# 2. Enrichissement : jointure stream-static + distance_band (sans UDF)
restaurants = (spark.read.schema(restaurant_schema).json(f"{BASE}/ref/restaurants.json")
               .select("restaurant_id", F.col("name").alias("restaurant_name"), "category"))
enriched = (dedup.join(F.broadcast(restaurants), "restaurant_id", "left")
            .withColumn("distance_band",
                        F.when(F.col("distance_km") < 2, "court")
                         .when(F.col("distance_km") <= 5, "moyen")
                         .otherwise("long"))
            .withColumn("date", F.to_date("event_time")))

# 3. Sink Silver : Parquet partitionne par city et date
q_silver = (enriched.writeStream.queryName("q1_silver")
            .format("parquet").option("path", SILVER)
            .option("checkpointLocation", f"{CKPT}/silver_orders_clean/")
            .partitionBy("city", "date").outputMode("append")
            .trigger(processingTime=TRIGGER).start())

# ------------------------------------------- lecture de Silver en streaming
silver_schema = StructType(enriched.schema.fields)
for _ in range(60):                                         # attendre le 1er fichier Silver
    try:
        if spark.read.parquet(SILVER).limit(1).count() > 0:
            break
    except Exception:
        pass
    print("... attente des premieres donnees Silver"); time.sleep(10)
silver = spark.readStream.schema(silver_schema).parquet(SILVER) \
              .withWatermark("event_time", "10 minutes")

# ---------------------------------------------------- Q2 : GOLD (tumbling)
tumbling = (silver.groupBy(F.window("event_time", "10 minutes"), "city")
            .agg(F.count("*").alias("nb_commandes"),
                 F.round(F.sum(F.when(F.col("status") == "DELIVERED", F.col("amount_mad"))), 2)
                  .alias("ca_mad"))
            .select(F.col("window.start").alias("window_start"),
                    F.col("window.end").alias("window_end"),
                    "city", "nb_commandes", F.coalesce("ca_mad", F.lit(0.0)).alias("ca_mad")))

USE_DELTA = not os.getenv("TEST_NO_DELTA")
if USE_DELTA:
    spark.sql(f"""CREATE TABLE IF NOT EXISTS delta.`{GOLD}`
                  (window_start TIMESTAMP, window_end TIMESTAMP, city STRING,
                   nb_commandes BIGINT, ca_mad DOUBLE) USING DELTA""")


def upsert_gold(batch_df, batch_id):
    """Sink idempotent : MERGE sur (window_start, city). Rejouer un batch ne cree pas de doublon."""
    if batch_df.isEmpty():
        return
    if not USE_DELTA:
        batch_df.orderBy("window_start", "city").show(truncate=False); return
    batch_df.createOrReplaceTempView("gold_updates")
    batch_df.sparkSession.sql(f"""
        MERGE INTO delta.`{GOLD}` t
        USING gold_updates s
        ON t.window_start = s.window_start AND t.city = s.city
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *""")
    print(f"[GOLD] batch {batch_id} : {batch_df.count()} lignes fusionnees dans Delta")


q_gold = (tumbling.writeStream.queryName("q2_gold_tumbling")
          .foreachBatch(upsert_gold).outputMode("update")
          .option("checkpointLocation", f"{CKPT}/gold_kpi_city_10min/")
          .trigger(processingTime=TRIGGER).start())

# ---------------------------------------- Q3 : sliding 10 min / 5 min, taux d'annulation
sliding = (silver.groupBy(F.window("event_time", "10 minutes", "5 minutes"), "city")
           .agg(F.count(F.when(F.col("status") == "CANCELLED", 1)).alias("annulees"),
                F.count(F.when(F.col("status") == "CREATED", 1)).alias("creees"))
           .withColumn("taux_annulation_pct",
                       F.round(100 * F.col("annulees") / F.greatest(F.col("creees"), F.lit(1)), 2)))
q_sliding = (sliding.writeStream.queryName("q3_sliding_annulation")
             .format("console").outputMode("update")
             .option("truncate", False).option("numRows", 16)
             .option("checkpointLocation", f"{CKPT}/console_sliding/")
             .trigger(processingTime=TRIGGER).start())

# --------------------------------------------- Q4 : session window par livreur
sessions = (silver.filter(F.col("courier_id").isNotNull())
            .groupBy(F.session_window("event_time", "5 minutes"), "courier_id")
            .agg(F.count("*").alias("nb_evenements"),
                 F.min("event_time").alias("debut"), F.max("event_time").alias("fin"))
            .withColumn("duree_min",
                        F.round((F.col("fin").cast("long") - F.col("debut").cast("long")) / 60, 1)))
q_session = (sessions.writeStream.queryName("q4_session_livreur")
             .format("console").outputMode("append")      # une session sort quand elle est fermee
             .option("truncate", False).option("numRows", 10)
             .option("checkpointLocation", f"{CKPT}/console_session/")
             .trigger(processingTime=TRIGGER).start())

print("\nPipeline lance (Silver, Gold, sliding, session). Ctrl+C pour arreter.\n")
try:
    t0 = time.time()
    while True:
        time.sleep(30)
        p = q_silver.lastProgress
        if p:
            print(f">>> [SILVER] batch={p['batchId']} lignes={p['numInputRows']} "
                  f"offsets_fin={p['sources'][0].get('endOffset')}")
        if os.getenv("DURATION") and time.time() - t0 > int(os.environ["DURATION"]):
            break
except KeyboardInterrupt:
    pass
for q in spark.streams.active:
    q.stop()
print("Requetes arretees proprement (offsets sauvegardes dans les checkpoints).")
spark.stop()
