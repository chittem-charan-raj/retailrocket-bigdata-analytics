#!/usr/bin/env bash
# Build the Scala project and run the three Spark applications against HDFS.
set -e
BASE=hdfs://localhost:9000/user/$USER/ecommerce
IN=$BASE/input/events.csv
[ -f target/scala-2.12/ecommerce-analytics_2.12-1.0.jar ] || sbt package
JAR=$(ls target/scala-2.12/ecommerce-analytics_2.12-*.jar | head -1)
hdfs dfs -rm -r -f $BASE/output
spark-submit --master "local[*]" --driver-memory 4g --class ecommerce.RddAnalytics      $JAR $IN $BASE/output/rdd_analytics
spark-submit --master "local[*]" --driver-memory 4g --class ecommerce.PurchasePrediction $JAR $IN $BASE/output/prediction 0.8
spark-submit --master "local[*]" --driver-memory 4g --class ecommerce.ItemGraphAnalysis  $JAR $IN $BASE/output/graph 2 20
echo "Results are in $BASE/output  (hdfs dfs -cat $BASE/output/prediction/prediction_metrics/part-*)"
