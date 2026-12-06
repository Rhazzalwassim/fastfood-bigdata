// Partie 6 - Analyse de graphe avec GraphX (Scala / RDD)
// Lancement : spark-shell --properties-file minio.conf -i partie6_graphx.scala
import org.apache.spark.graphx._
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.functions._
import spark.implicits._

val base = sys.env.getOrElse("LAKE", "s3a://lake")
val out = s"$base/gold/graph_analysis"
val subsetCity = "Casablanca"
val timings = scala.collection.mutable.ArrayBuffer[(String, Double)]()
def timed[T](label: String)(f: => T): T = {
  val t0 = System.nanoTime(); val r = f
  val dt = (System.nanoTime() - t0) / 1e9
  timings += ((label, math.round(dt * 1000) / 1000.0)); println(f"[temps] $label : $dt%.3f s"); r
}

// 1. Lecture des MEMES donnees Parquet que GraphFrames
val v = spark.read.parquet(s"$out/vertices")
val e = spark.read.parquet(s"$out/edges")

// 2. Identifiants texte (cust_, ord_, rest_, cour_) -> VertexId Long uniques
val idMap = v.select("id").as[String].rdd.zipWithUniqueId().toDF("id", "vid").cache()
println(s"Sommets : ${idMap.count()}  (identifiants Long uniques : ${idMap.select("vid").distinct().count()})")

val verticesRDD: RDD[(VertexId, (String, String, String))] =
  v.join(idMap, "id").select("vid", "id", "type", "city").rdd
   .map(r => (r.getLong(0), (r.getString(1), r.getString(2), Option(r.getString(3)).getOrElse(""))))

val edgesRDD: RDD[Edge[(String, String)]] =
  e.join(idMap.withColumnRenamed("id", "src").withColumnRenamed("vid", "srcId"), "src")
   .join(idMap.withColumnRenamed("id", "dst").withColumnRenamed("vid", "dstId"), "dst")
   .select("srcId", "dstId", "relationship", "city").rdd
   .map(r => Edge(r.getLong(0), r.getLong(1), (r.getString(2), Option(r.getString(3)).getOrElse(""))))

val graph = Graph(verticesRDD, edgesRDD).cache()
println(s"Graphe GraphX : ${graph.vertices.count()} sommets, ${graph.edges.count()} aretes")

// 3. Degres
val degrees = timed("GraphX degrees (graphe complet)") { val d = graph.degrees.cache(); d.count(); d }
val degDF = degrees.join(verticesRDD).map { case (_, (d, (id, t, c))) => (id, t, c, d) }
                   .toDF("id", "type", "city", "degree")
println("=== Top 5 restaurants et livreurs par degre (GraphX) ===")
degDF.filter($"type" === "restaurant").orderBy(desc("degree")).show(5, false)
degDF.filter($"type" === "courier").orderBy(desc("degree")).show(5, false)
degDF.write.mode("overwrite").parquet(s"$out/degrees_graphx")

// 4. Composantes connexes
val cc = timed("GraphX connectedComponents") { val c = graph.connectedComponents().vertices.cache(); c.count(); c }
val ccDF = cc.join(verticesRDD).map { case (_, (comp, (id, t, c))) => (id, t, c, comp) }
             .toDF("id", "type", "city", "component")
val ccSizes = ccDF.groupBy("component").count().orderBy(desc("count"))
println(s"=== Composantes connexes : ${ccSizes.count()} ===")
ccSizes.show(5, false)
ccDF.write.mode("overwrite").parquet(s"$out/components_graphx")

// 5. PageRank : sommets structurants (centralite != preuve de fraude ou de retard)
val pr = timed("GraphX pageRank (tol=0.001)") { val p = graph.pageRank(0.001).vertices.cache(); p.count(); p }
val prDF = pr.join(verticesRDD).map { case (_, (rank, (id, t, c))) => (id, t, c, rank) }
             .toDF("id", "type", "city", "pagerank")
println("=== Top 10 PageRank ===")
prDF.orderBy(desc("pagerank")).show(10, false)
println("=== PageRank moyen par type ===")
prDF.groupBy("type").agg(round(avg("pagerank"), 4).as("pagerank_moyen"), count("*").as("n")).show()
prDF.write.mode("overwrite").parquet(s"$out/pagerank_graphx")

// 6. Meme sous-ensemble que GraphFrames (aretes de la ville choisie)
val sub = graph.subgraph(epred = t => t.attr._2 == subsetCity)
val subDeg = timed(s"GraphX degrees (sous-ensemble $subsetCity)") { val d = sub.degrees.cache(); d.count(); d }
subDeg.join(verticesRDD).map { case (_, (d, (id, _, _))) => (id, d) }.toDF("id", "degree")
      .write.mode("overwrite").parquet(s"$out/degrees_subset_graphx")

timings.toSeq.toDF("etape", "secondes").write.mode("overwrite").parquet(s"$out/timings_graphx")
println("Termine.")
System.exit(0)
