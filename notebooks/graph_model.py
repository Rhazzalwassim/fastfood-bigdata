"""Partie 6 - Construction du modele de graphe FastFood.ma (sommets / aretes).

Sommets (id prefixe par type pour eviter les collisions) :
  cust_<customer_id>   type=customer
  ord_<order_id>       type=order
  rest_<restaurant_id> type=restaurant
  cour_<courier_id>    type=courier
Aretes :
  customer  -PLACED->          order
  order     -FROM_RESTAURANT-> restaurant
  order     -HANDLED_BY->      courier
"""
from pyspark.sql import functions as F, Window
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

RESTAURANT_SCHEMA = StructType([
    StructField("restaurant_id", StringType()), StructField("name", StringType()),
    StructField("city", StringType()), StructField("category", StringType()),
    StructField("latitude", DoubleType()), StructField("longitude", DoubleType()),
])
KEYS = ["order_id", "customer_id", "restaurant_id", "courier_id"]


def build_graph(spark, base):
    silver = spark.read.parquet(f"{base}/silver/orders_clean/")
    restaurants = spark.read.schema(RESTAURANT_SCHEMA).json(f"{base}/ref/restaurants.json")

    # Une ligne par commande : on garde l'etat le plus avance (DELIVERED/CANCELLED > PICKED_UP > CREATED)
    rank = (F.when(F.col("status").isin("DELIVERED", "CANCELLED"), 3)
             .when(F.col("status") == "PICKED_UP", 2).otherwise(1))
    w = Window.partitionBy("order_id").orderBy(rank.desc(), F.col("event_time").desc())
    orders = (silver.withColumn("rn", F.row_number().over(w)).filter("rn = 1").drop("rn"))

    # Controle qualite : cles manquantes et doublons
    checks = {"commandes_silver_lignes": silver.count(),
              "commandes_distinctes": orders.count()}
    nulls = orders.select([F.sum(F.col(k).isNull().cast("int")).alias(k) for k in KEYS]).first()
    checks.update({f"cle_manquante_{k}": int(nulls[k] or 0) for k in KEYS})
    orders = orders.dropna(subset=KEYS)
    checks["restaurant_inconnu_du_referentiel"] = (
        orders.join(restaurants, "restaurant_id", "left_anti").count())

    # ---- Sommets
    v_cust = orders.groupBy("customer_id").agg(F.first("city").alias("city")).select(
        F.concat(F.lit("cust_"), "customer_id").alias("id"), F.lit("customer").alias("type"),
        F.col("customer_id").alias("label"), "city")
    v_order = orders.select(
        F.concat(F.lit("ord_"), "order_id").alias("id"), F.lit("order").alias("type"),
        F.col("order_id").alias("label"), "city")
    v_rest = restaurants.select(
        F.concat(F.lit("rest_"), "restaurant_id").alias("id"), F.lit("restaurant").alias("type"),
        F.col("name").alias("label"), "city")
    v_cour = orders.groupBy("courier_id").agg(F.first("city").alias("city")).select(
        F.concat(F.lit("cour_"), "courier_id").alias("id"), F.lit("courier").alias("type"),
        F.col("courier_id").alias("label"), "city")
    vertices = v_cust.unionByName(v_order).unionByName(v_rest).unionByName(v_cour) \
                     .dropDuplicates(["id"])

    # ---- Aretes (ville, statut final et horodatage conserves)
    attrs = [F.col("city"), F.col("status"), F.col("event_time")]
    e_placed = orders.select(F.concat(F.lit("cust_"), "customer_id").alias("src"),
                             F.concat(F.lit("ord_"), "order_id").alias("dst"),
                             F.lit("PLACED").alias("relationship"), *attrs)
    e_rest = orders.select(F.concat(F.lit("ord_"), "order_id").alias("src"),
                           F.concat(F.lit("rest_"), "restaurant_id").alias("dst"),
                           F.lit("FROM_RESTAURANT").alias("relationship"), *attrs)
    e_cour = orders.select(F.concat(F.lit("ord_"), "order_id").alias("src"),
                           F.concat(F.lit("cour_"), "courier_id").alias("dst"),
                           F.lit("HANDLED_BY").alias("relationship"), *attrs)
    edges = e_placed.unionByName(e_rest).unionByName(e_cour) \
                    .dropDuplicates(["src", "dst", "relationship"])

    # Integrite : toute arete doit pointer vers des sommets existants
    ids = vertices.select("id")
    checks["aretes_orphelines"] = (
        edges.join(ids.withColumnRenamed("id", "src"), "src", "left_anti").count()
        + edges.join(ids.withColumnRenamed("id", "dst"), "dst", "left_anti").count())
    return vertices, edges, checks
