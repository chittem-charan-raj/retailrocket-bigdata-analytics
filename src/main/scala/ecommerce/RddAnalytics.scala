package ecommerce

import org.apache.spark.{SparkConf, SparkContext}
import org.apache.spark.rdd.RDD

/** Part 1 - Descriptive analytics using pure RDD transformations/actions
  * (map, filter, flatMap, reduceByKey, join, distinct, subtract, takeOrdered).
  *
  * args: <input events.csv (local or hdfs://)> <output dir>
  */
object RddAnalytics {

  def main(args: Array[String]): Unit = {
    require(args.length >= 2, "Usage: RddAnalytics <input> <outputDir>")
    val input  = args(0)
    val outDir = args(1)

    val conf = new SparkConf().setAppName("RetailRocket RDD Analytics")
    if (!conf.contains("spark.master")) conf.setMaster("local[*]")
    val sc = new SparkContext(conf)
    sc.setLogLevel("WARN")

    // flatMap over Option drops the header and malformed lines
    val events = sc.textFile(input).flatMap(line => Event.parse(line)).cache()

    println(s"Total valid events: ${events.count()}")

    // 1. Event type distribution
    val eventCounts = events.map(e => (e.event, 1L)).reduceByKey(_ + _).sortBy(-_._2)
    println("\n== Event counts =="); eventCounts.collect().foreach(println)

    // 2. Funnel by unique visitors (view -> addtocart -> transaction)
    val funnel = events.map(e => (e.event, e.visitor)).distinct()
      .map { case (ev, _) => (ev, 1L) }.reduceByKey(_ + _)
    println("\n== Unique visitors per stage =="); funnel.collect().foreach(println)

    // 3. Top 10 most viewed items
    val viewsPerItem = events.filter(_.event == "view").map(e => (e.item, 1L)).reduceByKey(_ + _)
    val topViewed = viewsPerItem.takeOrdered(10)(Ordering.by[(Long, Long), Long](-_._2))
    println("\n== Top 10 viewed items (item, views) =="); topViewed.foreach(println)

    // 4. Top 10 purchased items
    val buysPerItem = events.filter(_.event == "transaction").map(e => (e.item, 1L)).reduceByKey(_ + _)
    val topBought = buysPerItem.takeOrdered(10)(Ordering.by[(Long, Long), Long](-_._2))
    println("\n== Top 10 purchased items (item, purchases) =="); topBought.foreach(println)

    // 5. Item conversion rate (views -> purchases), items with >= 20 views
    val conversion = viewsPerItem.filter(_._2 >= 20).join(buysPerItem)
      .map { case (item, (v, b)) => (item, b.toDouble / v, v, b) }
    val topConv = conversion.takeOrdered(10)(Ordering.by[(Long, Double, Long, Long), Double](-_._2))
    println("\n== Top 10 items by conversion rate (views >= 20) ==")
    topConv.foreach { case (i, r, v, b) => println(f"item=$i rate=$r%.3f views=$v purchases=$b") }

    // 6. Activity by hour of day (UTC)
    val hourly = events.map(e => (((e.ts / 3600000L) % 24).toInt, 1L)).reduceByKey(_ + _).sortByKey()
    println("\n== Events per hour (UTC) =="); hourly.collect().foreach(println)

    // 7. Visitor engagement buckets (events per visitor)
    val perVisitor = events.map(e => (e.visitor, 1L)).reduceByKey(_ + _)
    val buckets = perVisitor.map { case (_, n) =>
      if (n == 1) "1" else if (n <= 5) "2-5" else if (n <= 20) "6-20" else "21+"
    }.map(b => (b, 1L)).reduceByKey(_ + _)
    println("\n== Visitors by number of events =="); buckets.collect().foreach(println)

    // 8. Cart abandonment: visitors who added to cart but never bought
    val carted = events.filter(_.event == "addtocart").map(e => (e.visitor, 1)).distinct()
    val bought = events.filter(_.event == "transaction").map(e => (e.visitor, 1)).distinct()
    val cartedN   = carted.count()
    val abandoned = carted.subtractByKey(bought).count()
    println(f"\nCart abandonment: $abandoned of $cartedN carting visitors never purchased " +
      f"(${100.0 * abandoned / math.max(cartedN, 1)}%.1f%%)")

    // Persist results as text (local path or HDFS)
    def save(name: String, rdd: RDD[String]): Unit = rdd.coalesce(1).saveAsTextFile(s"$outDir/$name")
    save("event_counts",    eventCounts.map { case (k, v) => s"$k,$v" })
    save("funnel",          funnel.map { case (k, v) => s"$k,$v" })
    save("top_viewed",      sc.parallelize(topViewed.map { case (i, n) => s"$i,$n" }.toSeq))
    save("top_purchased",   sc.parallelize(topBought.map { case (i, n) => s"$i,$n" }.toSeq))
    save("top_conversion",  sc.parallelize(topConv.map { case (i, r, v, b) => s"$i,$r,$v,$b" }.toSeq))
    save("hourly_activity", hourly.map { case (h, n) => s"$h,$n" })
    save("visitor_buckets", buckets.map { case (k, v) => s"$k,$v" })

    sc.stop()
  }
}
