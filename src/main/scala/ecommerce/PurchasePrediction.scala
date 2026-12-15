package ecommerce

import org.apache.spark.ml.Pipeline
import org.apache.spark.ml.classification.{LogisticRegression, LogisticRegressionModel}
import org.apache.spark.ml.evaluation.BinaryClassificationEvaluator
import org.apache.spark.ml.feature.VectorAssembler
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

/** Part 2 - Customer feature engineering (RDD) + purchase prediction (Spark MLlib).
  *
  * Leakage-free design: the timeline is split at a cutoff timestamp.
  *   - FEATURES are built only from events BEFORE the cutoff (observation window)
  *   - LABEL = 1 if the visitor makes a transaction AT/AFTER the cutoff (prediction window)
  *
  * args: <input events.csv> <output dir> [cutoffQuantile=0.8]
  */
object PurchasePrediction {

  def main(args: Array[String]): Unit = {
    require(args.length >= 2, "Usage: PurchasePrediction <input> <outputDir> [cutoffQuantile]")
    val input    = args(0)
    val outDir   = args(1)
    val quantile = if (args.length > 2) args(2).toDouble else 0.8

    val builder = SparkSession.builder().appName("RetailRocket Purchase Prediction")
    val spark = if (sys.props.contains("spark.master") || sys.env.contains("SPARK_MASTER")) builder.getOrCreate()
                else builder.master("local[*]").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    val sc = spark.sparkContext
    import spark.implicits._

    val events = sc.textFile(input).flatMap(line => Event.parse(line)).cache()

    // ---- 1. Choose the cutoff time (default: 80th percentile of event time)
    val cutoff = events.map(_.ts).toDF("ts").stat.approxQuantile("ts", Array(quantile), 0.001)(0).toLong
    println(s"Cutoff timestamp = $cutoff")

    val obs = events.filter(_.ts < cutoff)
    val fut = events.filter(_.ts >= cutoff)

    // ---- 2. Feature engineering with RDD reduceByKey
    // (views, carts, transactions, firstTs, lastTs) per visitor
    val agg = obs.map { e =>
      val v = if (e.event == "view") 1L else 0L
      val c = if (e.event == "addtocart") 1L else 0L
      val t = if (e.event == "transaction") 1L else 0L
      (e.visitor, (v, c, t, e.ts, e.ts))
    }.reduceByKey { (a, b) =>
      (a._1 + b._1, a._2 + b._2, a._3 + b._3, math.min(a._4, b._4), math.max(a._5, b._5))
    }

    // number of distinct items interacted with
    val uniqueItems = obs.map(e => (e.visitor, e.item)).distinct()
      .map { case (v, _) => (v, 1L) }.reduceByKey(_ + _)

    // label source: visitors who buy in the prediction window
    val buyers = fut.filter(_.event == "transaction").map(_.visitor).distinct().map(v => (v, 1.0))

    val rows = agg.join(uniqueItems).leftOuterJoin(buyers).map {
      case (vid, (((views, carts, txns, first, last), uniq), label)) =>
        (vid, views, carts, txns, uniq, first, last, label.getOrElse(0.0))
    }

    val dayMs = 86400000.0
    val data = rows
      .toDF("visitorid", "views", "carts", "prev_txns", "unique_items", "first_ts", "last_ts", "label")
      .withColumn("active_days", (col("last_ts") - col("first_ts")) / dayMs)
      .withColumn("recency_days", (lit(cutoff) - col("last_ts")) / dayMs)
      .withColumn("cart_view_ratio", col("carts") / (col("views") + 1.0))
      .withColumn("has_prev_purchase", when(col("prev_txns") > 0, 1.0).otherwise(0.0))
      .cache()

    val total = data.count()
    val pos   = data.filter(col("label") === 1.0).count()
    val neg   = total - pos
    println(s"Visitors: $total  | future buyers (label=1): $pos  | non-buyers: $neg")
    require(pos > 0 && neg > 0, "Need both classes - try a different cutoff quantile.")

    // ---- 3. Handle class imbalance with instance weights
    val wPos = neg.toDouble / total
    val wNeg = pos.toDouble / total
    val weighted = data.withColumn("weight", when(col("label") === 1.0, wPos).otherwise(wNeg))

    val Array(train, test) = weighted.randomSplit(Array(0.8, 0.2), seed = 42L)
    train.cache(); test.cache()

    // ---- 4. MLlib pipeline: VectorAssembler -> Logistic Regression
    val featureCols = Array("views", "carts", "prev_txns", "unique_items",
      "active_days", "recency_days", "cart_view_ratio", "has_prev_purchase")
    val assembler = new VectorAssembler().setInputCols(featureCols).setOutputCol("features")
    val lr = new LogisticRegression()
      .setLabelCol("label").setFeaturesCol("features").setWeightCol("weight")
      .setMaxIter(100).setRegParam(0.01).setElasticNetParam(0.0)

    val model = new Pipeline().setStages(Array(assembler, lr)).fit(train)
    val predictions = model.transform(test).cache()

    // ---- 5. Evaluation
    val aucRoc = new BinaryClassificationEvaluator().setLabelCol("label")
      .setRawPredictionCol("rawPrediction").setMetricName("areaUnderROC").evaluate(predictions)
    val aucPr = new BinaryClassificationEvaluator().setLabelCol("label")
      .setRawPredictionCol("rawPrediction").setMetricName("areaUnderPR").evaluate(predictions)

    val cm = predictions.groupBy("label", "prediction").count().collect()
      .map(r => ((r.getDouble(0), r.getDouble(1)), r.getLong(2))).toMap
    val tp = cm.getOrElse((1.0, 1.0), 0L).toDouble
    val fp = cm.getOrElse((0.0, 1.0), 0L).toDouble
    val tn = cm.getOrElse((0.0, 0.0), 0L).toDouble
    val fn = cm.getOrElse((1.0, 0.0), 0L).toDouble
    val accuracy  = (tp + tn) / math.max(tp + tn + fp + fn, 1.0)
    val precision = if (tp + fp > 0) tp / (tp + fp) else 0.0
    val recall    = if (tp + fn > 0) tp / (tp + fn) else 0.0
    val f1        = if (precision + recall > 0) 2 * precision * recall / (precision + recall) else 0.0
    val majority  = math.max(tn + fp, tp + fn) / math.max(tp + tn + fp + fn, 1.0)

    val lrModel = model.stages(1).asInstanceOf[LogisticRegressionModel]
    val coefLines = featureCols.zip(lrModel.coefficients.toArray)
      .map { case (n, c) => f"  $n%-20s $c%12.6f" }

    val report = Seq(
      "=== Purchase Prediction - Logistic Regression (Spark MLlib) ===",
      s"Cutoff quantile: $quantile (timestamp $cutoff)",
      s"Visitors: $total (buyers=$pos, non-buyers=$neg); train/test = 80/20",
      f"AUC-ROC           : $aucRoc%.4f",
      f"AUC-PR            : $aucPr%.4f",
      f"Accuracy          : $accuracy%.4f   (majority-class baseline: $majority%.4f)",
      f"Precision         : $precision%.4f",
      f"Recall            : $recall%.4f",
      f"F1-score          : $f1%.4f",
      s"Confusion matrix  : TP=${tp.toLong} FP=${fp.toLong} TN=${tn.toLong} FN=${fn.toLong}",
      f"Intercept         : ${lrModel.intercept}%.6f",
      "Coefficients (on standardized-internally features):") ++ coefLines

    println("\n" + report.mkString("\n"))
    sc.parallelize(report, 1).saveAsTextFile(s"$outDir/prediction_metrics")
    model.write.overwrite().save(s"$outDir/lr_model")

    spark.stop()
  }
}
