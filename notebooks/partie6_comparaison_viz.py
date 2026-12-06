# Partie 6 - Comparaison GraphX / GraphFrames + visualisations (PNG dans le dossier data/)
import os
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import networkx as nx                                      # pip install networkx
from pyspark.sql import functions as F
from spark_session import get_spark

BASE = os.getenv("LAKE", "s3a://lake")
OUT = f"{BASE}/gold/graph_analysis"
PNG = os.getenv("PNG_DIR", "/home/jovyan/data")
spark = get_spark("FastFood-Partie6-Comparaison", os.getenv("SPARK_MASTER", "spark://spark-master:7077"))
spark.sparkContext.setLogLevel("WARN")
rd = lambda name: spark.read.parquet(f"{OUT}/{name}")

# 1. Comparaison des degres sur le meme sous-ensemble
gf, gx = rd("degrees_subset_graphframes"), rd("degrees_subset_graphx")
cmp = (gf.withColumnRenamed("degree", "deg_graphframes")
         .join(gx.withColumnRenamed("degree", "deg_graphx"), "id", "full_outer"))
n = cmp.count()
diff = cmp.filter(~F.col("deg_graphframes").eqNullSafe(F.col("deg_graphx"))).count()
print("=== Comparaison des degres (sous-ensemble Casablanca) ===")
print(f"Sommets compares : {n}   |   degres differents : {diff}")
cmp.orderBy(F.desc("deg_graphframes")).show(10, False)
cmp.write.mode("overwrite").parquet(f"{OUT}/comparaison_degres")

print("=== Temps mesures ===")
t = (rd("timings_graphframes").withColumn("outil", F.lit("GraphFrames (PySpark)"))
     .unionByName(rd("timings_graphx").withColumn("outil", F.lit("GraphX (Scala)"))))
t.select("outil", "etape", "secondes").show(truncate=False)

# 2. Graphique : lecture par ville
city = rd("motifs_par_ville").toPandas().set_index("city")
fig, axes = plt.subplots(1, 3, figsize=(15, 4))
city["commandes"].plot.bar(ax=axes[0], color="#4C72B0", title="Commandes par ville")
city["commandes_par_livreur"].plot.bar(ax=axes[1], color="#55A868", title="Commandes par livreur")
city[["pct_livrees", "pct_annulees"]].plot.bar(ax=axes[2], title="% livrees / annulees")
for ax in axes: ax.set_xlabel(""); ax.tick_params(axis="x", rotation=0)
plt.tight_layout(); plt.savefig(f"{PNG}/graphe_par_ville.png", dpi=120); plt.close()

# 3. Visualisation d'un motif : le restaurant le plus actif de chaque ville (25 commandes max)
fig, axes = plt.subplots(2, 2, figsize=(16, 14))
paths = rd("motifs_chemins")
top = rd("top_restaurants")
colors = {"customer": "#8172B2", "order": "#CCB974", "restaurant": "#C44E52", "courier": "#55A868"}
for ax, c in zip(axes.flat, sorted(city.index)):
    rid = top.filter(F.col("city") == c).orderBy(F.desc("nb_commandes")).first()["id"]
    sample = paths.filter(F.col("restaurant") == rid).limit(25).toPandas()
    G = nx.DiGraph()
    for _, r in sample.iterrows():
        G.add_node(r.customer, t="customer"); G.add_node(r.order, t="order")
        G.add_node(r.restaurant, t="restaurant"); G.add_node(r.courier, t="courier")
        G.add_edge(r.customer, r.order); G.add_edge(r.order, r.restaurant); G.add_edge(r.order, r.courier)
    pos = nx.spring_layout(G, seed=42, k=0.6)
    nx.draw_networkx(G, pos, ax=ax, node_size=[600 if G.nodes[x]["t"] in ("restaurant", "courier") else 120 for x in G],
                     node_color=[colors[G.nodes[x]["t"]] for x in G], with_labels=False,
                     arrows=True, arrowsize=8, edge_color="#999999", width=0.6)
    nx.draw_networkx_labels(G, pos, ax=ax, font_size=7,
                            labels={x: x for x in G if G.nodes[x]["t"] in ("restaurant", "courier")})
    ax.set_title(f"{c} : {rid} - {len(sample)} commandes, clients et livreurs"); ax.axis("off")
handles = [plt.Line2D([], [], marker="o", ls="", color=v, label=k) for k, v in colors.items()]
fig.legend(handles=handles, loc="lower center", ncol=4)
plt.tight_layout(); plt.savefig(f"{PNG}/graphe_motifs_restaurants.png", dpi=110); plt.close()
print(f"Images : {PNG}/graphe_par_ville.png et {PNG}/graphe_motifs_restaurants.png")
spark.stop()
