#!/usr/bin/env bash
# Same pipeline on the local file system (no Hadoop daemons needed) - handy for quick tests.
set -e
IN=${1:-data/events.csv}
rm -rf out
sbt package
JAR=$(ls target/scala-2.12/ecommerce-analytics_2.12-*.jar | head -1)
spark-submit --master "local[*]" --driver-memory 4g --class ecommerce.RddAnalytics      $JAR $IN out/rdd_analytics
spark-submit --master "local[*]" --driver-memory 4g --class ecommerce.PurchasePrediction $JAR $IN out/prediction 0.8
spark-submit --master "local[*]" --driver-memory 4g --class ecommerce.ItemGraphAnalysis  $JAR $IN out/graph 2 20
cat out/prediction/prediction_metrics/part-*
