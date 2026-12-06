# Partie 3 - Spark SQL et DataFrames
import os, time
from pyspark.sql import functions as F
from pyspark.sql.types import (StructType, StructField, StringType, DoubleType,
                               IntegerType, TimestampType)
from spark_session import get_spark

BASE = os.getenv("LAKE", "s3a://lake")
spark = get_spark("FastFood-Partie3-SQL", os.getenv("SPARK_MASTER", "spark://spark-master:7077"))

# 1. Schemas explicites (pas d'inference)
order_schema = StructType([
    StructField("order_id", StringType(), False),
    StructField("restaurant_id", StringType(), True),
    StructField("customer_id", StringType(), True),
    StructField("city", StringType(), True),
    StructField("status", StringType(), True),
    StructField("amount_mad", DoubleType(), True),
    StructField("items_count", IntegerType(), True),
    StructField("distance_km", DoubleType(), True),
    StructField("courier_id", StringType(), True),
    StructField("event_time", TimestampType(), True),
])
restaurant_schema = StructType([
    StructField("restaurant_id", StringType(), False),
    StructField("name", StringType(), True),
    StructField("city", StringType(), True),
    StructField("category", StringType(), True),
    StructField("latitude", DoubleType(), True),
    StructField("longitude", DoubleType(), True),
])

orders = spark.read.schema(order_schema).json(f"{BASE}/bronze/history/orders_history.jsonl")
restaurants = spark.read.schema(restaurant_schema).json(f"{BASE}/ref/restaurants.json")
orders.printSchema()

t0 = time.time()
delivered = (orders.filter(F.col("status") == "DELIVERED")
                   .dropDuplicates(["order_id", "status"])
                   .cache())

# 2a. CA par ville - API DataFrame
ca_df = (delivered.groupBy("city")
         .agg(F.round(F.sum("amount_mad"), 2).alias("ca_mad"),
              F.count("*").alias("nb_commandes"),
              F.round(F.avg("amount_mad"), 2).alias("panier_moyen"))
         .orderBy(F.desc("ca_mad")))
ca_df.show()
print(f"Temps CA par ville (DataFrame) : {time.time() - t0:.2f} s")

# 2b. Meme calcul en SQL
delivered.createOrReplaceTempView("delivered")
spark.sql("""
    SELECT city, ROUND(SUM(amount_mad), 2) AS ca_mad, COUNT(*) AS nb_commandes,
           ROUND(AVG(amount_mad), 2) AS panier_moyen
    FROM delivered GROUP BY city ORDER BY ca_mad DESC
""").show()

# 3. Jointure avec le referentiel : CA par categorie et par ville
r = restaurants.select("restaurant_id", "name", "category")   # city deja dans orders
joined = delivered.join(r, "restaurant_id", "left")
ca_cat = (joined.groupBy("city", "category")
          .agg(F.round(F.sum("amount_mad"), 2).alias("ca_mad"), F.count("*").alias("nb"))
          .orderBy("city", F.desc("ca_mad")))
ca_cat.show(40, truncate=False)

# 4. UDF distance_band vs when/otherwise
@F.udf(returnType=StringType())
def distance_band(d):
    if d is None:
        return None
    if d < 2:
        return "court"
    if d <= 5:
        return "moyen"
    return "long"

t = time.time()
joined.withColumn("distance_band", distance_band("distance_km")) \
      .groupBy("distance_band").count().collect()
t_udf = time.time() - t

band_native = (F.when(F.col("distance_km") < 2, "court")
                .when(F.col("distance_km") <= 5, "moyen")
                .otherwise("long"))
t = time.time()
joined.withColumn("distance_band", band_native).groupBy("distance_band").count().collect()
t_native = time.time() - t
print(f"UDF Python : {t_udf:.2f} s  |  when/otherwise : {t_native:.2f} s")
joined.withColumn("distance_band", band_native).groupBy("distance_band").count().show()

# 5. Ecriture Parquet nettoye, partitionne par city (couche Silver)
clean = (orders.dropDuplicates(["order_id", "status"])
               .filter(F.col("order_id").isNotNull())
               .join(r, "restaurant_id", "left")
               .withColumn("distance_band", band_native))
(clean.write.mode("overwrite").partitionBy("city")
      .parquet(f"{BASE}/silver/orders_history/"))
print("Parquet ecrit :", f"{BASE}/silver/orders_history/")

# 6. Plans d'execution (logique, optimise Catalyst, physique)
# (version non mise en cache pour un plan lisible)
delivered_nc = orders.filter(F.col("status") == "DELIVERED").dropDuplicates(["order_id", "status"])
print("\n=== explain(True) - jointure (petite table -> BroadcastHashJoin attendu) ===")
delivered_nc.join(r, "restaurant_id", "left").groupBy("city", "category").agg(F.sum("amount_mad")).explain(True)

print("\n=== Meme jointure, broadcast desactive -> SortMergeJoin ===")
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", -1)
delivered_nc.join(r, "restaurant_id").groupBy("city", "category").agg(F.sum("amount_mad")).explain()
spark.conf.unset("spark.sql.autoBroadcastJoinThreshold")

print(f"\nTemps total Partie 3 : {time.time() - t0:.2f} s")
input("Entree pour arreter Spark (garde la Spark UI ouverte)...") if os.getenv("KEEP_UI") else None
spark.stop()
