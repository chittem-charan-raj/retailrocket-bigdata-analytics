package ecommerce

import org.apache.spark.graphx.{Edge, Graph, VertexId}
import org.apache.spark.{SparkConf, SparkContext}

/** Part 3 - GraphX item co-view network.
  * Two items are connected if the same visitor viewed both; the edge weight is the
  * number of visitors that did. PageRank finds the most "central" items.
  *
  * args: <input events.csv> <output dir> [minCoViews=2] [maxItemsPerVisitor=20]
  */
object ItemGraphAnalysis {

  def main(args: Array[String]): Unit = {
    require(args.length >= 2, "Usage: ItemGraphAnalysis <input> <outputDir> [minCoViews] [maxItemsPerVisitor]")
    val input    = args(0)
    val outDir   = args(1)
    val minCo    = if (args.length > 2) args(2).toInt else 2
    val maxItems = if (args.length > 3) args(3).toInt else 20

    val conf = new SparkConf().setAppName("RetailRocket Item Graph")
    if (!conf.contains("spark.master")) conf.setMaster("local[*]")
    val sc = new SparkContext(conf)
    sc.setLogLevel("WARN")

    val events = sc.textFile(input).flatMap(line => Event.parse(line))

    // distinct items viewed per visitor (capped to avoid quadratic blow-up for bots/heavy users)
    val itemsPerVisitor = events.filter(_.event == "view").map(e => (e.visitor, e.item)).distinct()
      .groupByKey().mapValues(_.toArray.sorted.take(maxItems)).filter(_._2.length > 1)

    // flatMap: every unordered item pair viewed by the same visitor
    val pairCounts = itemsPerVisitor.flatMap { case (_, items) =>
      for (i <- items.indices; j <- (i + 1) until items.length) yield ((items(i), items(j)), 1)
    }.reduceByKey(_ + _).filter(_._2 >= minCo)

    // undirected graph = edges in both directions
    val edges = pairCounts.flatMap { case ((a, b), w) => Seq(Edge(a, b, w), Edge(b, a, w)) }
    val graph = Graph.fromEdges(edges, 0)

    val nV = graph.numVertices
    val nE = graph.numEdges / 2
    println(s"Co-view graph: $nV items, $nE co-view links (min co-views = $minCo)")

    val topRank = graph.pageRank(0.001).vertices
      .takeOrdered(10)(Ordering.by[(VertexId, Double), Double](-_._2))
    println("\n== Top 10 items by PageRank =="); topRank.foreach { case (i, r) => println(f"item=$i rank=$r%.4f") }

    val topDeg = graph.degrees.takeOrdered(10)(Ordering.by[(VertexId, Int), Int](-_._2))
    println("\n== Top 10 items by number of co-viewed neighbours =="); topDeg.foreach(println)

    val nComp = graph.connectedComponents().vertices.map(_._2).distinct().count()
    println(s"\nConnected components (item communities): $nComp")

    sc.parallelize(topRank.map { case (i, r) => s"$i,$r" }.toSeq, 1).saveAsTextFile(s"$outDir/pagerank_top10")
    sc.parallelize(Seq(s"items=$nV", s"links=$nE", s"components=$nComp"), 1).saveAsTextFile(s"$outDir/graph_summary")

    sc.stop()
  }
}
