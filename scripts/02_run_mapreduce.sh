#!/usr/bin/env bash
# Compile and run both Hadoop MapReduce jobs on HDFS.
set -e
BASE=/user/$USER/ecommerce
mkdir -p build/mr
javac -cp "$(hadoop classpath)" -d build/mr mapreduce/*.java
jar cf build/mr.jar -C build/mr .
hdfs dfs -rm -r -f $BASE/mr_event_counts $BASE/mr_item_counts
hadoop jar build/mr.jar EventCountJob     $BASE/input/events.csv $BASE/mr_event_counts
hadoop jar build/mr.jar ItemEventCountJob $BASE/input/events.csv $BASE/mr_item_counts
echo "--- event counts ---";   hdfs dfs -cat $BASE/mr_event_counts/part-r-*
echo "--- first item counts ---"; hdfs dfs -cat $BASE/mr_item_counts/part-r-* | head -10
