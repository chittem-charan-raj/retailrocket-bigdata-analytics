# Large-Scale E-Commerce Customer Behavior Analytics and Purchase Prediction Using Hadoop and Spark

BL.SC.U4CSE24211 C. Charan Raj · BL.SC.U4CSE24228 M. Nikhilesh · BL.SC.U4CSE24238 R. Arun kumar
Guide: Ms. Sangita — Dept. of CSE, ASE

Dataset: RetailRocket E-commerce Dataset (`events.csv`, ~2.7 M events: `timestamp, visitorid, event, itemid, transactionid`).

## 1. What is implemented (mapped to the report)

| Report item | Where |
|---|---|
| Data stored in **HDFS** | `scripts/01_hdfs_setup.sh` |
| **Hadoop MapReduce** processing | `mapreduce/EventCountJob.java`, `mapreduce/ItemEventCountJob.java`, `scripts/02_run_mapreduce.sh` |
| **Spark + Scala RDD** (map, filter, flatMap, reduceByKey) | `src/main/scala/ecommerce/RddAnalytics.scala` (8 analyses: event counts, visitor funnel, top viewed/purchased items, item conversion rate, hourly activity, engagement buckets, cart abandonment) |
| **Customer-level features** (views, cart additions, previous transactions) | `PurchasePrediction.scala` (RDD `reduceByKey` + `join`) |
| **Spark MLlib Logistic Regression** purchase prediction | `PurchasePrediction.scala` |
| Spark SQL / DataFrames (ref [7]) | feature columns + evaluation in `PurchasePrediction.scala` |
| GraphX (ref [10]) | `ItemGraphAnalysis.scala` (item co-view graph, PageRank, components) |

### ML design (important for the viva)
* The timeline is split at a **cutoff** (80th percentile of timestamps).
* **Features** use only events *before* the cutoff: views, carts, previous transactions, unique items, active days, recency, cart/view ratio, has-previous-purchase.
* **Label** = 1 if the visitor buys *after* the cutoff. This avoids data leakage (using the future to predict the future).
* Buyers are rare, so training uses **class weights**; evaluation reports AUC-ROC, AUC-PR, precision, recall, F1, confusion matrix and a majority-class baseline (accuracy alone is misleading on imbalanced data).

## 2. Setup
Java 11 or 17, Hadoop 3.x, Spark 3.5.x (Scala 2.12 build), sbt 1.9+. On Windows use WSL2 (Ubuntu) — it is far easier than native Hadoop on Windows.

1. Download the dataset from https://www.kaggle.com/retailrocket/ecommerce-dataset and put `events.csv` in `data/`.
   No internet / no Kaggle account yet? Generate synthetic test data with the same schema:
   `python3 data/generate_sample_data.py 20000 data/events_sample.csv` (use only to test; report results on the real data).
2. Start HDFS: `start-dfs.sh` (single-node, pseudo-distributed).

## 3. Run
```bash
./scripts/01_hdfs_setup.sh data/events.csv      # put data in HDFS
./scripts/02_run_mapreduce.sh                   # Hadoop MapReduce jobs
./scripts/03_run_spark.sh                       # RDD analytics + MLlib + GraphX on HDFS
# or, without Hadoop daemons:
./scripts/04_run_local_no_hdfs.sh data/events.csv
```
Results: `hdfs dfs -cat /user/$USER/ecommerce/output/prediction/prediction_metrics/part-*` (or `out/...` for the local run).
IntelliJ: open the folder as an sbt project and run the `main` objects with program arguments `data/events.csv out/x`
(on Java 17 add VM option `--add-opens=java.base/sun.nio.ch=ALL-UNNAMED`; `spark-submit` handles this itself).

## 4. Suggested report sections to add (using YOUR real outputs)
Introduction & objectives · System architecture (HDFS → MapReduce/Spark → MLlib/GraphX) · Dataset description · Implementation (this code) · Results (paste outputs/charts from your run) · Conclusion & future work (e.g. Random Forest/GBT, session features, cluster deployment).

## 5. Notes
* Tuning knobs: cutoff quantile (arg 3 of `PurchasePrediction`), `regParam`, `maxIter`, graph `minCoViews`/`maxItemsPerVisitor`.
* The 8 GB RAM / single machine setup in the report is enough for the full 2.7 M-row file in local mode.
