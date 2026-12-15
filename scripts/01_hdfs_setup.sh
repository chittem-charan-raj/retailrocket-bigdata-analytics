#!/usr/bin/env bash
# Upload the dataset to HDFS. Usage: ./scripts/01_hdfs_setup.sh data/events.csv
set -e
LOCAL=${1:-data/events.csv}
hdfs dfs -mkdir -p /user/$USER/ecommerce/input
hdfs dfs -put -f "$LOCAL" /user/$USER/ecommerce/input/events.csv
hdfs dfs -ls -h /user/$USER/ecommerce/input
hdfs fsck /user/$USER/ecommerce/input/events.csv -files -blocks | tail -15   # shows HDFS block layout
