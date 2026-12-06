# Partie 6 - Analyse de graphe avec GraphFrames (PySpark)
import os, time
from pyspark.sql import functions as F
from spark_session import get_spark, GRAPHFRAMES
from graph_model import build_graph

BASE = os.getenv("LAKE", "s3a://lake")
OUT = f"{BASE}/gold/graph_analysis"
SUBSET_CITY = "Casablanca"          # sous-ensemble identique pour la comparaison avec GraphX

spark = get_spark("FastFood-Partie6-GraphFrames",
                  os.getenv("SPARK_MASTER", "spark://spark-master:7077"),
                  extra_packages=[GRAPHFRAMES])
spark.sparkContext.setLogLevel("WARN")
from graphframes import GraphFrame                          # pip install graphframes-py

timings = []
def timed(label, fn):
    t = time.time(); r = fn(); dt = round(time.time() - t, 3)
    timings.append((label, dt)); print(f"[temps] {label} : {dt} s"); return r

def save(df, name):
    df.write.mode("overwrite").parquet(f"{OUT}/{name}")
    print(f"  -> exporte : {OUT}/{name}")

# 1-2. Modele de graphe + controles
vertices, edges, checks = build_graph(spark, BASE)
vertices, edges = vertices.cache(), edges.cache()
print("\n=== Controles qualite ===")
for k, v in checks.items():
    print(f"  {k:<38} {v}")
print("\n=== Sommets par type ===");   vertices.groupBy("type").count().orderBy("type").show()
print("=== Aretes par relation ==="); edges.groupBy("relationship").count().show()
save(vertices, "vertices"); save(edges, "edges")

# 3. GraphFrame + degres
g = GraphFrame(vertices, edges)
deg = g.degrees.cache()
timed("GraphFrames degrees (graphe complet)", deg.count)
indeg, outdeg = g.inDegrees, g.outDegrees
save(deg.join(vertices.select("id", "type", "city"), "id"), "degrees_graphframes")

top_rest = (indeg.join(vertices, "id").filter("type = 'restaurant'")
            .select("id", "label", "city", F.col("inDegree").alias("nb_commandes"))
            .orderBy(F.desc("nb_commandes")))
top_cour = (indeg.join(vertices, "id").filter("type = 'courier'")
            .select("id", "label", "city", F.col("inDegree").alias("nb_commandes"))
            .orderBy(F.desc("nb_commandes")))
print("=== Top 10 restaurants (nombre de commandes = inDegree) ==="); top_rest.show(10, False)
print("=== Top 10 livreurs (nombre de commandes = inDegree) ===");    top_cour.show(10, False)
print("=== Clients les plus actifs (outDegree) ===")
outdeg.join(vertices, "id").filter("type = 'customer'").orderBy(F.desc("outDegree")).show(5, False)
save(top_rest, "top_restaurants"); save(top_cour, "top_couriers")

# 4. Motifs de livraison
paths = (g.find("(c)-[p]->(o); (o)-[f]->(r); (o)-[h]->(l)")
         .filter("p.relationship = 'PLACED' AND f.relationship = 'FROM_RESTAURANT' "
                 "AND h.relationship = 'HANDLED_BY'")
         .select(F.col("c.id").alias("customer"), F.col("o.id").alias("order"),
                 F.col("r.id").alias("restaurant"), F.col("l.id").alias("courier"),
                 F.col("o.city").alias("city"), F.col("f.status").alias("status"),
                 F.col("f.event_time").alias("event_time")))
paths = paths.cache()
timed("GraphFrames motif client->commande->restaurant + livreur", paths.count)
print("=== Exemples de chemins client -> commande -> restaurant / commande -> livreur ===")
paths.show(5, False)

by_city = (paths.groupBy("city")
           .agg(F.count("*").alias("commandes"),
                F.countDistinct("customer").alias("clients"),
                F.countDistinct("restaurant").alias("restaurants"),
                F.countDistinct("courier").alias("livreurs"),
                F.round(100 * F.avg((F.col("status") == "DELIVERED").cast("int")), 1).alias("pct_livrees"),
                F.round(100 * F.avg((F.col("status") == "CANCELLED").cast("int")), 1).alias("pct_annulees"))
           .withColumn("commandes_par_livreur", F.round(F.col("commandes") / F.col("livreurs"), 1))
           .orderBy("city"))
print("=== Repartition par ville ==="); by_city.show(truncate=False)
save(by_city, "motifs_par_ville"); save(paths, "motifs_chemins")

# Concentrations inhabituelles (a VERIFIER, pas une preuve de fraude)
pairs = paths.groupBy("city", "courier", "restaurant").agg(F.count("*").alias("nb"))
stats = pairs.groupBy("city").agg(F.avg("nb").alias("moy"), F.stddev("nb").alias("ecart_type"))
conc = (pairs.join(stats, "city")
        .withColumn("z_score", F.round((F.col("nb") - F.col("moy")) / F.col("ecart_type"), 2))
        .filter("z_score >= 3 AND nb >= 3").orderBy(F.desc("z_score")))
print("=== Paires livreur-restaurant inhabituellement frequentes (z-score >= 3) ===")
conc.show(10, False)
repeat = (paths.groupBy("customer", "restaurant", "city").agg(F.count("*").alias("nb"))
          .filter("nb >= 3").orderBy(F.desc("nb")))
print("=== Clients commandant >= 3 fois au meme restaurant ==="); repeat.show(10, False)
save(conc, "concentrations_livreur_restaurant"); save(repeat, "clients_recurrents")

# 6. Sous-ensemble identique pour la comparaison avec GraphX
sub_e = edges.filter(F.col("city") == SUBSET_CITY)
sub_ids = sub_e.select(F.col("src").alias("id")).union(sub_e.select(F.col("dst").alias("id"))).distinct()
sub_g = GraphFrame(vertices.join(sub_ids, "id"), sub_e)
sub_deg = sub_g.degrees.cache()
timed(f"GraphFrames degrees (sous-ensemble {SUBSET_CITY})", sub_deg.count)
save(sub_deg, "degrees_subset_graphframes")

save(spark.createDataFrame(timings, "etape STRING, secondes DOUBLE"), "timings_graphframes")
print("\nTermine. Lancer ensuite partie6_graphx.scala puis partie6_comparaison_viz.py")
spark.stop()
