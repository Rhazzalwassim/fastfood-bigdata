# Partie 2 - Traitement batch avec SparkCore (RDD)
import json, os, time
from spark_session import get_spark

BASE = os.getenv("LAKE", "s3a://lake")
spark = get_spark("FastFood-Partie2-RDD", os.getenv("SPARK_MASTER", "spark://spark-master:7077"))
sc = spark.sparkContext
t0 = time.time()

# 1. Chargement + parsing (transformations : lazy)
raw = sc.textFile(f"{BASE}/bronze/history/orders_history.jsonl")
orders = raw.map(json.loads)

# 2. filter : commandes DELIVERED (+ suppression des doublons order_id/status)
delivered = (orders.filter(lambda o: o["status"] == "DELIVERED")
                   .map(lambda o: (o["order_id"], o))
                   .reduceByKey(lambda a, b: a)        # dedoublonnage
                   .values()
                   .cache())

# 3. CA total par ville : map + reduceByKey
ca_ville = delivered.map(lambda o: (o["city"], o["amount_mad"])) \
                    .reduceByKey(lambda a, b: a + b)

# 4. Panier moyen par ville en un seul passage (somme, nombre) avec aggregateByKey
sum_count = delivered.map(lambda o: (o["city"], o["amount_mad"])) \
    .aggregateByKey((0.0, 0),
                    lambda acc, v: (acc[0] + v, acc[1] + 1),       # dans une partition
                    lambda a, b: (a[0] + b[0], a[1] + b[1]))       # entre partitions
panier_moyen = sum_count.mapValues(lambda sc_: (round(sc_[0], 2), sc_[1], round(sc_[0] / sc_[1], 2)))

print("\n=== CA et panier moyen par ville (DELIVERED) ===")
print(f"{'Ville':<12}{'CA (MAD)':>14}{'Nb cmd':>9}{'Panier moyen':>14}")
for city, (ca, n, avg) in sorted(panier_moyen.collect(), key=lambda x: -x[1][0]):   # ACTION
    print(f"{city:<12}{ca:>14,.2f}{n:>9}{avg:>14.2f}")

# 5. Top 5 des restaurants par nombre de commandes livrees
top5 = delivered.map(lambda o: (o["restaurant_id"], 1)) \
                .reduceByKey(lambda a, b: a + b) \
                .takeOrdered(5, key=lambda x: -x[1])                    # ACTION
print("\n=== Top 5 restaurants (commandes livrees) ===")
for rid, n in top5:
    print(f"{rid}: {n}")

# 6. Lineage
print("\n=== Lineage de ca_ville (toDebugString) ===")
print(ca_ville.toDebugString().decode())
print("CA par ville (collect) :", ca_ville.collect())                   # ACTION

print(f"\nTemps total Partie 2 (RDD) : {time.time() - t0:.2f} s")
print("Spark UI :", sc.uiWebUrl, "-> onglet Jobs / Stages / DAG Visualization")
# Transformations (lazy) : textFile, map, filter, reduceByKey, values, aggregateByKey, mapValues
# Actions (declenchent un job) : collect, takeOrdered, count
input("Appuie sur Entree pour arreter Spark (garde la Spark UI ouverte pour les captures)...") \
    if os.getenv("KEEP_UI") else None
spark.stop()
