import org.apache.spark.graphx.{Edge, Graph}
import org.apache.spark.sql.functions._
import spark.implicits._

sc.setLogLevel("WARN")

val hadoop = sc.hadoopConfiguration
hadoop.set("fs.s3a.endpoint", "http://minio:9000")
hadoop.set("fs.s3a.path.style.access", "true")
hadoop.set("fs.s3a.connection.ssl.enabled", "false")
hadoop.set("fs.s3a.access.key", "sahlpayadmin")
hadoop.set("fs.s3a.secret.key", "sahlpay-local-2026")
hadoop.set(
  "fs.s3a.aws.credentials.provider",
  "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider"
)

val base = "s3a://lake/gold/graph_analysis"

val sommets = spark.read.parquet(s"$base/model/vertices")
val aretes = spark.read.parquet(s"$base/model/edges")

// GraphX demande un identifiant numérique unique pour chaque sommet.
val index = sommets.select("id", "type_sommet").as[(String, String)].rdd
  .sortBy(_._1)
  .zipWithIndex()
  .map { case ((id, typeSommet), numero) => (id, typeSommet, numero) }
  .toDF("id", "type_sommet", "vid")
  .cache()

val sommetsRDD = index.as[(String, String, Long)].rdd
  .map { case (id, typeSommet, vid) => (vid, (id, typeSommet)) }

val sources = index.select(col("id").as("src"), col("vid").as("src_vid"))
val destinations = index.select(col("id").as("dst"), col("vid").as("dst_vid"))

val aretesRDD = aretes
  .join(sources, Seq("src"))
  .join(destinations, Seq("dst"))
  .select("src_vid", "dst_vid", "relation")
  .as[(Long, Long, String)].rdd
  .map { case (src, dst, relation) => Edge(src, dst, relation) }

val graphe = Graph(sommetsRDD, aretesRDD, ("", "inconnu"))

val virements = graphe.subgraph(
  vpred = (_, sommet) => sommet._2 == "wallet",
  epred = lien => lien.attr == "TRANSFERS_TO"
).cache()

val portefeuilles = index.filter($"type_sommet" === "wallet").select("id", "vid")

val degresGraphX = portefeuilles
  .join(virements.degrees.toDF("vid", "degree_graphx"), Seq("vid"), "left")
  .na.fill(0, Seq("degree_graphx"))
  .select("id", "degree_graphx")

val degresGraphFrames = spark.read.parquet(s"$base/degrees/transfers")
  .select($"id", $"degree".as("degree_graphframes"))

val comparaison = degresGraphX.join(degresGraphFrames, Seq("id"), "full")
val ecarts = comparaison.filter(
  $"degree_graphx".isNull ||
  $"degree_graphframes".isNull ||
  $"degree_graphx" =!= $"degree_graphframes"
).count()

println(s"Portefeuilles comparés : ${comparaison.count()}")
println(s"Écarts de degré : $ecarts")
require(ecarts == 0, "Les degrés GraphX et GraphFrames doivent correspondre")

comparaison.orderBy(desc("degree_graphx"), col("id")).show(10, false)

println("Taille des principales composantes connexes")
virements.connectedComponents().vertices.toDF("vid", "composante")
  .groupBy("composante").count()
  .orderBy(desc("count"))
  .show(10, false)

println("Portefeuilles les mieux classés par PageRank")
virements.staticPageRank(15).vertices.toDF("vid", "pagerank")
  .join(portefeuilles, Seq("vid"))
  .select("id", "pagerank")
  .orderBy(desc("pagerank"), col("id"))
  .show(10, false)