// =============================================================================
// Partie 6 : analyse du graphe des transactions SahlPay avec GraphX (Scala)
//
// Entrées : tables exportées par partie6_graphframes.ipynb (mêmes sommets / arêtes)
//   s3a://lake/gold/graph/vertices/   (id String, type)
//   s3a://lake/gold/graph/edges/      (src, dst, relationship, nb_tx, montant_total, ...)
// Sorties :
//   s3a://lake/gold/graph/vertex_ids/       correspondance id String -> VertexId Long
//   s3a://lake/gold/graph/graphx_metrics/   degrés, composante connexe, PageRank par compte
//   s3a://lake/gold/graph/graphx_timings/   temps d'exécution par étape
//
// Lancement (Spark 3.5.1, Scala 2.12, Java 11) :
//   docker exec -it -w /home/work/work jupyter /opt/spark/bin/spark-shell \
//       --properties-file graphx.conf -i graphx_analysis.scala
// =============================================================================
import org.apache.spark.graphx._
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.functions._

spark.sparkContext.setLogLevel("WARN")
val LAKE = "s3a://lake"

def chrono[T](label: String)(f: => T): (T, Double) = {
  val t0 = System.nanoTime
  val r = f
  val s = (System.nanoTime - t0) / 1e9
  println(f"[GraphX] $label%-28s : $s%.2f s")
  (r, s)
}

// ---------------------------------------------------------------------------
// 1. Lecture des tables et VertexId Long unique et stable
//    (rang de l'identifiant dans l'ordre alphabétique : même id -> même VertexId)
// ---------------------------------------------------------------------------
val vDF = spark.read.parquet(s"$LAKE/gold/graph/vertices/").select("id", "type")
val eDF = spark.read.parquet(s"$LAKE/gold/graph/edges/")

val idMap = vDF.rdd.map(r => (r.getString(0), r.getString(1)))
  .sortByKey()
  .zipWithIndex()
  .map { case ((id, typ), vid) => (vid, id, typ) }
  .toDF("vid", "id", "type").cache()
println(s"Sommets : ${idMap.count()}")
idMap.groupBy("type").count().orderBy("type").show()

val verticesRDD: RDD[(VertexId, (String, String))] =
  idMap.rdd.map(r => (r.getLong(0), (r.getString(1), r.getString(2))))

val srcIds = idMap.select($"id".as("src"), $"vid".as("srcId"))
val dstIds = idMap.select($"id".as("dst"), $"vid".as("dstId"))
// attribut d'arête : (relationship, nb_tx, montant_total)
val edgesRDD: RDD[Edge[(String, Long, Double)]] = eDF.join(srcIds, "src").join(dstIds, "dst")
  .select("srcId", "dstId", "relationship", "nb_tx", "montant_total").rdd
  .map(r => Edge(r.getLong(0), r.getLong(1), (r.getString(2), r.getLong(3), r.getDouble(4))))

// ---------------------------------------------------------------------------
// 2. Graphe complet comptes - appareils - commerçants
// ---------------------------------------------------------------------------
val graph: Graph[(String, String), (String, Long, Double)] = Graph(verticesRDD, edgesRDD).cache()
println(s"Graphe complet : ${graph.numVertices} sommets, ${graph.numEdges} arêtes")
graph.edges.map(_.attr._1).countByValue().toSeq.sorted.foreach { case (rel, n) => println(f"  $rel%-14s $n") }

// Exemple d'usage des triplets : appareils utilisés par le plus de comptes
graph.triplets.filter(_.attr._1 == "USES_DEVICE")
  .map(t => (t.dstAttr._1, 1)).reduceByKey(_ + _)
  .sortBy(-_._2).take(5)
  .foreach { case (d, n) => println(s"  appareil $d : $n comptes") }

// ---------------------------------------------------------------------------
// 3. Sous-graphe des transferts (wallet -> wallet)
// ---------------------------------------------------------------------------
val (transfers, tLoad) = chrono("sous-graphe TRANSFERS_TO") {
  val t = graph.subgraph(epred = e => e.attr._1 == "TRANSFERS_TO",
                         vpred = (_, attr) => attr._2 == "wallet").cache()
  t.numVertices; t.numEdges
  t
}
println(s"Transferts : ${transfers.numVertices} comptes, ${transfers.numEdges} arêtes")

// 3a. Degrés (tous les comptes, 0 si aucun transfert)
val (degDF, tDeg) = chrono("degrees (in/out/total)") {
  val withIn = transfers.vertices.leftJoin(transfers.inDegrees) { (_, attr, d) => (attr._1, d.getOrElse(0)) }
  val withAll = withIn.leftJoin(transfers.outDegrees) { (_, a, d) => (a._1, a._2, d.getOrElse(0)) }
  val df = withAll.map { case (vid, (id, in, out)) => (vid, id, in, out, in + out) }
    .toDF("vid", "id", "inDegree_graphx", "outDegree_graphx", "degree_graphx").cache()
  df.count()
  df
}
println("Top 10 inDegree (émetteurs distincts) :")
degDF.orderBy(desc("inDegree_graphx")).show(10, false)

// 3b. Composantes connexes
val (ccDF, tCC) = chrono("connectedComponents") {
  val cc = transfers.connectedComponents().vertices.toDF("vid", "component_graphx").cache()
  cc.count()
  cc
}
println("Distribution des tailles de composantes :")
ccDF.groupBy("component_graphx").count()
  .groupBy($"count".as("taille")).agg(count("*").as("nb_composantes"))
  .orderBy(desc("taille")).show(20)

// 3c. PageRank (convergence à 1e-4)
val (prDF, tPR) = chrono("pageRank (tol = 0.0001)") {
  val pr = transfers.pageRank(0.0001).vertices.toDF("vid", "pagerank").cache()
  pr.count()
  pr
}

// ---------------------------------------------------------------------------
// 4. Résultats
// ---------------------------------------------------------------------------
val metrics = degDF.join(ccDF, "vid").join(prDF, "vid")
println("Top 10 PageRank :")
metrics.orderBy(desc("pagerank")).select("id", "pagerank", "inDegree_graphx", "outDegree_graphx", "component_graphx")
  .show(10, false)

idMap.write.mode("overwrite").parquet(s"$LAKE/gold/graph/vertex_ids/")
metrics.write.mode("overwrite").parquet(s"$LAKE/gold/graph/graphx_metrics/")
Seq(("sous-graphe", tLoad), ("degrees", tDeg), ("connectedComponents", tCC), ("pageRank", tPR))
  .toDF("etape", "secondes").write.mode("overwrite").parquet(s"$LAKE/gold/graph/graphx_timings/")
println("Écrit : s3a://lake/gold/graph/{vertex_ids, graphx_metrics, graphx_timings}/")

spark.stop()
System.exit(0)
