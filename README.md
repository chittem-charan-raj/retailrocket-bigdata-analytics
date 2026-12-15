<div align="center">

# 🚀 RetailRocket Big Data Analytics

### Clickstream in, decisions out: HDFS + Java MapReduce + Spark (RDD · MLlib · GraphX) + a 6-tab Streamlit control room

[Architecture](#-system-architecture) • [Dataflow & Combiner](#-execution-flow--combiner-mechanics) • [Benchmarks](#-key-performance-benchmarks) • [6-Tab UI Tour](#-interactive-6-tab-dashboard-tour) • [Quickstart](#-quickstart--execution) • [Viva Q&A](#-engineering-decisions--viva-deep-dive)

<br>

![Hadoop](https://img.shields.io/badge/Hadoop-3.3.6-66CCFF?style=for-the-badge&logo=apachehadoop&logoColor=black)
![Apache Spark](https://img.shields.io/badge/Apache%20Spark-3.5.1%20%C2%B7%20RDD%20%7C%20MLlib%20%7C%20GraphX-E25A1C?style=for-the-badge&logo=apachespark&logoColor=white)
![Java MapReduce](https://img.shields.io/badge/Java-MapReduce-007396?style=for-the-badge&logo=openjdk&logoColor=white)
![Scala](https://img.shields.io/badge/Scala-2.12.18-DC322F?style=for-the-badge&logo=scala&logoColor=white)
![Python](https://img.shields.io/badge/Python-3.x-3776AB?style=for-the-badge&logo=python&logoColor=white)
![Streamlit](https://img.shields.io/badge/Streamlit-Dashboard-FF4B4B?style=for-the-badge&logo=streamlit&logoColor=white)
![Plotly](https://img.shields.io/badge/Plotly-Interactive%20Charts-3F4F75?style=for-the-badge&logo=plotly&logoColor=white)

<sub>Built by <b>C. Charan Raj</b>, <b>M. Nikhilesh</b> and <b>R. Arun Kumar</b> · Amrita School of Engineering, Bengaluru</sub>

</div>

---

## 🎯 What This Platform Solves

An end-to-end distributed big-data pipeline built over the [RetailRocket](https://www.kaggle.com/datasets/retailrocket/ecommerce-dataset) e-commerce clickstream (`timestamp, visitorid, event, itemid, transactionid`).

One raw dataset lands in **Hadoop HDFS**. Two distributed compute engines (**Java MapReduce** and **Apache Spark**) process it in parallel across four analytical workloads, and every `part-*` partition syncs into one interactive **6-tab Streamlit + Plotly control room**.

| Business / Engineering Question | Distributed Engine | Implementation |
|---|---|---|
| How many views, carts, and purchases occur per product without saturating network I/O? | **Java MapReduce + Custom Combiner** | `EventCountJob.java`, `ItemEventCountJob.java` |
| Where does the visitor funnel leak, and which UTC hours/days drive peak traffic? | **Apache Spark RDD** | `RddAnalytics.scala` |
| Which active shoppers are about to buy (without future data leakage)? | **Apache Spark MLlib** | `PurchasePrediction.scala` |
| Which anchor products bridge browsing sessions across the catalog? | **Apache Spark GraphX** | `ItemGraphAnalysis.scala` |
| How can analysts inspect raw HDFS partitions, filter SKUs, and run live what-if predictions? | **Streamlit + Plotly Control Room** | `dashboard.py` |

---

## 🧩 System Architecture

### 1. End-to-End 5-Stage Distributed Topology

```mermaid
flowchart TB
    subgraph INGEST["Stage 1 · Data Ingestion & Live Control"]
        CSV["📄 Raw Clickstream CSV<br/>data/events.csv · 160,752 rows<br/>20,000 unique visitors"]
        UI_CTRL["🎛️ Streamlit Sidebar Control<br/>Upload CSV (up to 200 MB) · Sync HDFS"]
    end

    subgraph STORAGE["Stage 2 · Distributed Storage Layer"]
        HDFS[("🗄️ Hadoop HDFS (hdfs://localhost:9000)<br/>/user/$USER/ecommerce/input/events.csv")]
    end

    subgraph COMPUTE["Stage 3 & 4 · Parallel Distributed Compute Engines"]
        MR["⚙️ Stage 3: Java MapReduce<br/>EventCountJob & ItemEventCountJob<br/>SumReducer as Local Combiner<br/>160,752 → 9,201 keys (94.3% cut)"]
        RDD["⚡ Stage 4A: Spark RDD<br/>Funnel (6.26% → 22.41%)<br/>24h UTC Traffic & 7×24 Heatmap"]
        ML["🧠 Stage 4B: Spark MLlib<br/>Weighted Logistic Regression<br/>80th-Pct Temporal Holdout Split<br/>ROC-AUC = 0.7406"]
        GX["🕸️ Stage 4C: Spark GraphX<br/>Directed Co-View Network & PageRank<br/>4,749 Items · 80,013 Edges · 1 Component"]
    end

    subgraph SERVING["Stage 5 · Partition Sync & Interactive Analytics UI"]
        LOCAL["📂 local_output/ Partitions<br/>mr_event_counts · mr_item_counts<br/>rdd_analytics · prediction · graph"]
        DASH["📊 6-Tab Streamlit + Plotly Dashboard<br/>0. Architecture | 1. Funnel & MR | 2. Item Explorer<br/>3. ML Predictor | 4. GraphX | 5. Raw HDFS"]
    end

    CSV --> HDFS
    UI_CTRL -. "Ingest / Trigger" .-> HDFS
    HDFS --> MR
    HDFS --> RDD
    HDFS --> ML
    HDFS --> GX

    MR --> LOCAL
    RDD --> LOCAL
    ML --> LOCAL
    GX --> LOCAL
    LOCAL <--> DASH

    classDef ingest fill:#1e293b,stroke:#38bdf8,stroke-width:2px,color:#f8fafc;
    classDef store fill:#0b3d91,stroke:#93c5fd,stroke-width:2px,color:#ffffff;
    classDef mr fill:#007396,stroke:#7dd3fc,stroke-width:2px,color:#ffffff;
    classDef spark fill:#c2410c,stroke:#fdba74,stroke-width:2px,color:#ffffff;
    classDef ui fill:#be123c,stroke:#fda4af,stroke-width:2px,color:#ffffff;

    class CSV,UI_CTRL ingest;
    class HDFS store;
    class MR mr;
    class RDD,ML,GX spark;
    class LOCAL,DASH ui;
```

### 2. Layer-by-Layer Architecture Mapping

| Stage | Module / Script | Input → Output | Architectural Role |
|---|---|---|---|
| **1 → 2** | `scripts/01_hdfs_setup.sh` | `data/events.csv` → `/user/$USER/ecommerce/input/events.csv` | Provisions HDFS directories, loads clickstream blocks, and verifies block health via `hdfs fsck`. |
| **3** | `mapreduce/EventCountJob.java`<br>`mapreduce/ItemEventCountJob.java` | HDFS CSV → `mr_event_counts/`, `mr_item_counts/` | Emits `(itemid, event)` pairs and runs `SumReducer` locally as a **Combiner** before network shuffle. |
| **4A** | `src/main/scala/ecommerce/RddAnalytics.scala` | HDFS CSV → `output/rdd_analytics/*` | Computes event composition, visitor funnel rates, hourly traffic, and 7-day × 24-hour activity grids. |
| **4B** | `src/main/scala/ecommerce/PurchasePrediction.scala` | HDFS CSV → `output/prediction/*` | Splits timeline at the 80th-percentile timestamp, engineers 8 visitor features, and fits weighted Logistic Regression. |
| **4C** | `src/main/scala/ecommerce/ItemGraphAnalysis.scala` | HDFS CSV → `output/graph/*` | Builds session co-view edges (`minCoViews = 2`, `maxItemsPerVisitor = 20`) and executes PageRank + Connected Components. |
| **5** | `dashboard.py` | `local_output/**/part-*` → `http://localhost:8501` | Syncs HDFS outputs, renders interactive Plotly diagnostics, and powers the live **MLlib Intent Score Simulator**. |

---

## ⚙️ Execution Flow & Combiner Mechanics

<details>
<summary><b>🔍 Expand Sequence Diagram: How the Java Combiner Cuts Shuffle Traffic by 94.3%</b></summary>
<br>

```mermaid
sequenceDiagram
    autonumber
    participant HDFS as Hadoop HDFS Block
    participant Map as Java Mapper (ItemEventCountJob)
    participant Comb as Local Combiner (SumReducer)
    participant Net as Network Shuffle & Sort
    participant Red as Final Reducer (SumReducer)

    HDFS->>Map: Stream 160,752 clickstream rows
    Map->>Comb: Emit 160,752 raw ((itemid, event), 1) pairs
    Note over Comb: Local in-memory aggregation on DataNode<br/>Folds 151,551 duplicate keys before disk/network I/O
    Comb->>Net: Transmit only 9,201 pre-aggregated (key, partial_sum) pairs
    Net->>Red: Group & sort 9,201 keys (94.3% payload reduction)
    Red->>HDFS: Write final part-r-00000 to /mr_item_counts
```

</details>

<details>
<summary><b>🕒 Expand Dataflow Diagram: Leakage-Free Temporal Holdout in Spark MLlib</b></summary>
<br>

```mermaid
flowchart LR
    RAW["160,752 Timestamped Events"] --> SPLIT{"80th Percentile<br/>Timestamp Cutoff"}
    SPLIT -- "ts < cutoff (Past Window)" --> FEAT["Feature Engineering (8 Features)<br/>views · carts · prev_txns · unique_items<br/>active_days · recency_days · cart_view_ratio · has_prev_purchase"]
    SPLIT -- "ts >= cutoff (Future Window)" --> LABEL["Target Label Extraction<br/>y = 1 if visitor has transaction in future window else 0"]
    FEAT --> COHORT["17,797 Visitor Feature Vectors<br/>(Standardized + Class-Weighted)"]
    LABEL --> COHORT
    COHORT --> TRAIN["80/20 Visitor Split (Seed 42)<br/>Weighted Logistic Regression"]
    TRAIN --> EVAL["ROC-AUC = 0.7406 · Buyer Recall = 66.7%<br/>Live Intent Simulator (50% Boundary)"]
```

</details>

---

## 📊 Key Performance Benchmarks

<div align="center">

<table>
  <tr>
    <td align="center" width="25%"><h1>160,752</h1><b>Valid events</b><br>20,000 unique visitors</td>
    <td align="center" width="25%"><h1>94.3%</h1><b>Shuffle payload cut</b><br>by the MapReduce combiner</td>
    <td align="center" width="25%"><h1>0.7406</h1><b>ROC-AUC</b><br>temporal holdout (random = 0.50)</td>
    <td align="center" width="25%"><h1>80,013</h1><b>Co-view edges</b><br>4,749 items · 1 component</td>
  </tr>
</table>

</div>

### Event Mix & Conversion Funnel

| Event Type | Event Count | Share of Traffic | Funnel Transition | Conversion Rate |
|---|---:|---:|---|---:|
| `view` | 149,309 | 92.88% | — | — |
| `addtocart` | 9,348 | 5.82% | `view` → `addtocart` | **6.26%** |
| `transaction` | 2,095 | 1.30% | `addtocart` → `transaction` | **22.41%** |
| **Total** | **160,752** | **100.00%** | Overall `view` → `transaction` | **1.40%** |

### MapReduce Combiner Efficiency (`ItemEventCountJob`)

| Metric | Value | Engineering Impact |
|---|---:|---|
| Raw Mapper Output Records | 160,752 | Baseline records emitted before Combiner |
| Post-Combiner Keys Transmitted | 9,201 | Unique `(itemid, event)` keys entering shuffle |
| Records Folded Locally on DataNode | 151,551 | Eliminated from network serialization & sort |
| **Shuffle Payload Reduction** | **94.3%** | Major reduction in disk spill & network I/O |

### Product-Level Benchmarks (Tab 2 · Item Explorer)

| Product ID | Views | Add-to-Carts | Purchases | Cart Rate | View → Buy Conversion |
|---|---:|---:|---:|---:|---:|
| `1000` | 6,439 | 385 | 91 | 5.98% | **1.41%** |
| `1001` | 3,603 | 240 | 56 | 6.66% | **1.55%** |

*(Filtered across **1,473** active products meeting the minimum views threshold.)*

---

## 🎯 Interactive 6-Tab Dashboard Tour

> Place your captured PNGs inside `docs/screenshots/` using the exact filenames below so every expanded section displays its dashboard preview on GitHub.

<details open>
<summary><b>Tab 0 · Architecture & Overview</b> — system topology, event composition & top visitors</summary>
<br>

![Architecture and overview](docs/screenshots/01_architecture.png)

- **Visualizes:** The 5-stage HDFS/MapReduce/Spark architecture, event composition donut (`92.88%` views, `5.82%` add-to-cart, `1.30%` transactions), and the top 10 most active visitors by session depth.
- **Takeaway:** Purchase events represent a thin `1.30%` slice of overall clickstream activity—motivating class-weighted ML prediction and funnel leak diagnostics.

</details>

<details>
<summary><b>Tab 1 · Funnel & MapReduce</b> — conversion drop-off, UTC heatmaps & combiner savings</summary>
<br>

![Funnel and MapReduce](docs/screenshots/02_funnel_mapreduce.png)

- **Visualizes:** Three-stage conversion funnel (`6.26%` view → cart, `22.41%` cart → purchase), 24-hour UTC traffic profile, 7-day × 24-hour activity heatmap, and MapReduce Combiner shuffle reduction (`160,752` → `9,201` keys, **94.3%** reduction).
- **Takeaway:** Nearly 1 in 4 cart additions converts to a completed purchase; the primary optimization opportunity is moving browsers from product view to cart.

</details>

<details>
<summary><b>Tab 2 · Item Explorer</b> — SKU-level demand, popularity vs. conversion bubble chart & CSV export</summary>
<br>

![Item explorer](docs/screenshots/03_item_explorer.png)

- **Visualizes:** Interactive *Minimum Views Filter* (`1,473` matching items), *Top 15 Items: Views vs. Carts vs. Purchases* grouped bar chart, *Product Popularity vs. Conversion Efficiency* bubble chart, and the sortable MapReduce aggregation table with **Download Item Analytics CSV**.
- **Takeaway:** High traffic does not guarantee peak efficiency—`Item 1001` converts at **1.55%** vs. `Item 1000` at **1.41%** despite lower raw view volume.

</details>

<details>
<summary><b>Tab 3 · ML Purchase Predictor</b> — temporal holdout ROC curve & live intent simulator</summary>
<br>

![ML purchase predictor](docs/screenshots/04_ml_predictor.png)

- **Visualizes:** Temporal Holdout ROC Curve (**ROC-AUC = 0.7406** vs. `0.50` baseline, **66.7%** buyer recall across `17,797` visitors), standardized coefficients across 8 behavioral features (`cart_view_ratio` = `+1.68`), and the interactive **MLlib Intent Score Simulator** (`50%` decision boundary classifying `Buyer` vs. `Browser / Abandonment Risk`).
- **Takeaway:** Real-time cart-to-view engagement ratio is the strongest behavioral signal for triggering targeted checkout retention interventions.

</details>

<details>
<summary><b>Tab 4 · GraphX Recommender</b> — co-view topology & PageRank anchor products</summary>
<br>

![GraphX recommender](docs/screenshots/05_graphx_recommender.png)

- **Visualizes:** Directed product co-view network (**4,749** product vertices, **80,013** co-view edges, **1** connected component), PageRank centrality rankings, and degree-based hub topology.
- **Takeaway:** Filtering edges to `≥ 2` co-views and capping visitor contributions at `20` items removes bot noise while preserving a single connected catalog graph for "customers also viewed" recommendations.

</details>

<details>
<summary><b>Tab 5 · Raw HDFS Partitions</b> — distributed storage audit trail</summary>
<br>

![Raw HDFS partitions](docs/screenshots/06_hdfs_partitions.png)

- **Visualizes:** Direct inspection of every synced `part-*` partition file (`local_output/mr_item_counts/`, `rdd_analytics/`, `prediction/`, `graph/`) alongside the sidebar's **Sync Latest Outputs from HDFS** trigger.
- **Takeaway:** Provides full lineage auditability—every visual metric on Tabs 0–4 traces back directly to raw Hadoop HDFS output partitions.

</details>

---

## 🚀 Quickstart & Execution

### Prerequisites

| Component | Version / Configuration |
|---|---|
| **JDK** | OpenJDK 8 or 11 |
| **Hadoop** | 3.3.6 (Pseudo-distributed mode, NameNode at `hdfs://localhost:9000`) |
| **Apache Spark** | 3.5.1 (Scala 2.12 build: `spark-core`, `spark-sql`, `spark-mllib`, `spark-graphx`) |
| **sbt** | 1.x |
| **Python** | 3.x with `streamlit`, `pandas`, `numpy`, `plotly` |

### Execution & Verification Checklist

- [ ] **Start HDFS:** Run `start-dfs.sh` (Ubuntu/WSL) or `start-dfs.cmd` (Windows) and verify `NameNode`, `DataNode`, and `SecondaryNameNode` via `jps`
- [ ] **Ingest Dataset:** Run `./scripts/01_hdfs_setup.sh data/events.csv` and verify `/user/$USER/ecommerce/input/events.csv`
- [ ] **Run Java MapReduce:** Run `./scripts/02_run_mapreduce.sh` to execute `EventCountJob` and `ItemEventCountJob` with `SumReducer` combiner
- [ ] **Run Spark Jobs:** Run `./scripts/03_run_spark.sh` to build the fat JAR via `sbt package` and execute `RddAnalytics`, `PurchasePrediction`, and `ItemGraphAnalysis`
- [ ] **Launch Dashboard:** Run `streamlit run dashboard.py`, open `http://localhost:8501`, and click **Sync Latest Outputs from HDFS**

### Run by Operating System

<details open>
<summary><b>🐧 Ubuntu / WSL (Recommended)</b></summary>
<br>

```bash
# 0. Start Hadoop HDFS daemons
start-dfs.sh && jps

# 1. Stage dataset into HDFS
./scripts/01_hdfs_setup.sh data/events.csv

# 2. Compile & execute Java MapReduce + Combiner jobs
./scripts/02_run_mapreduce.sh

# 3. Package Scala project & run Spark RDD, MLlib, and GraphX
./scripts/03_run_spark.sh

# 4. Start the interactive Streamlit dashboard
pip install streamlit pandas numpy plotly
streamlit run dashboard.py
```

*Running without HDFS daemons?* Use `./scripts/04_run_local_no_hdfs.sh data/events.csv` to run the Spark analytical jobs directly against local storage.

</details>

<details>
<summary><b>🪟 Windows PowerShell / CMD</b></summary>
<br>

```powershell
# 0. Start HDFS
start-dfs.cmd
jps

# 1. Upload dataset to HDFS
$B = "/user/$env:USERNAME/ecommerce"
hdfs dfs -mkdir -p "$B/input"
hdfs dfs -put -f data\events.csv "$B/input/events.csv"

# 2. Compile & execute Java MapReduce
New-Item -ItemType Directory -Force build\mr | Out-Null
$cp = hadoop classpath
javac -cp $cp -d build\mr (Get-ChildItem mapreduce\*.java).FullName
jar cf build\mr.jar -C build\mr .
hdfs dfs -rm -r -f "$B/mr_event_counts" "$B/mr_item_counts"
hadoop jar build\mr.jar EventCountJob     "$B/input/events.csv" "$B/mr_event_counts"
hadoop jar build\mr.jar ItemEventCountJob "$B/input/events.csv" "$B/mr_item_counts"

# 3. Package & execute Spark RDD, MLlib, and GraphX
sbt package
$H   = "hdfs://localhost:9000$B"
$JAR = (Get-ChildItem target\scala-2.12\ecommerce-analytics_2.12-*.jar | Select-Object -First 1).FullName
hdfs dfs -rm -r -f "$B/output"
spark-submit --master "local[*]" --driver-memory 4g --class ecommerce.RddAnalytics       $JAR "$H/input/events.csv" "$H/output/rdd_analytics"
spark-submit --master "local[*]" --driver-memory 4g --class ecommerce.PurchasePrediction $JAR "$H/input/events.csv" "$H/output/prediction" 0.8
spark-submit --master "local[*]" --driver-memory 4g --class ecommerce.ItemGraphAnalysis  $JAR "$H/input/events.csv" "$H/output/graph" 2 20

# 4. Launch Streamlit UI
pip install streamlit pandas numpy plotly
streamlit run dashboard.py
```

</details>

---

## 🧠 Engineering Decisions & Viva Deep-Dive

<details>
<summary><b>Q1. Why did the custom Java Combiner cut intermediate shuffle traffic by 94.3%?</b></summary>
<br>

Both MapReduce jobs emit `(key, 1)` for every input event (`160,752` records). Because integer addition is both **associative** and **commutative**, registering `SumReducer` as the local combiner (`job.setCombinerClass(SumReducer.class)`) allows each Mapper node to pre-aggregate identical `(itemid, event)` keys in memory before disk spill and network transfer. Across `ItemEventCountJob`, `151,551` duplicate records are collapsed locally—leaving only `9,201` unique `(itemid, event)` keys to cross the network shuffle phase (`151,551 / 160,752 = 94.3%`).

</details>

<details>
<summary><b>Q2. Why does a Temporal Holdout Split prevent data leakage compared to random splitting?</b></summary>
<br>

In clickstream modeling, randomly splitting rows or computing visitor-level aggregates across the entire timeline leaks future purchase events into historical features (`prev_txns`, `has_prev_purchase`, `recency_days`). `PurchasePrediction.scala` enforces strict chronological separation by slicing the dataset at the **80th-percentile timestamp**: all behavioral features are computed strictly from events where `ts < cutoff`, while binary purchase labels (`y ∈ {0, 1}`) are derived exclusively from transactions occurring at `ts >= cutoff`.

</details>

<details>
<summary><b>Q3. Why evaluate with ROC-AUC (0.7406) and Buyer Recall (66.7%) instead of raw accuracy?</b></summary>
<br>

Completed transactions account for only **1.30%** of clickstream events (`2,095` of `160,752`). A trivial majority-class classifier predicting "no purchase" for every visitor achieves ~98.7% accuracy while failing to identify a single buyer. To counter class imbalance, we apply inverse-frequency instance weights (`wPos = neg/total`, `wNeg = pos/total`) during Logistic Regression training and evaluate ranking discrimination via **ROC-AUC (0.7406)** alongside **Buyer Recall (66.7%)**.

</details>

<details>
<summary><b>Q4. Why combine Java MapReduce and Apache Spark in a single architecture?</b></summary>
<br>

Each engine handles the workload suited to its execution model:
- **Java MapReduce** excels at single-pass, fault-tolerant key-value aggregation over HDFS blocks where Combiner optimization directly minimizes network shuffle.
- **Apache Spark** keeps intermediate RDDs and feature matrices in distributed memory, avoiding repeated HDFS disk writes across iterative gradient descent (`PurchasePrediction.scala`) and multi-step PageRank message passing (`ItemGraphAnalysis.scala`).

</details>

---

## 👥 Contributors & Module Ownership

| Team Member | Distributed Layer & Backend | Dashboard & UI Deliverable |
|---|---|---|
| **C. Charan Raj** | Hadoop HDFS setup & orchestration scripts (`01`–`04`), Java MapReduce jobs + custom combiner (`EventCountJob`, `ItemEventCountJob`) | Tab 0 · Architecture & Overview, Tab 5 · Raw HDFS Partitions |
| **M. Nikhilesh** | Spark RDD analytics (`RddAnalytics.scala`), session conversion funnel & UTC temporal heatmap engine | Tab 1 · Funnel & MapReduce |
| **R. Arun Kumar** | Spark MLlib temporal purchase predictor (`PurchasePrediction.scala`), Spark GraphX co-view PageRank (`ItemGraphAnalysis.scala`), `Event.scala` parser | Tab 2 · Item Explorer, Tab 3 · ML Purchase Predictor + Intent Simulator, Tab 4 · GraphX Recommender, `dashboard.py` |

---

## 🗂 Repository Layout

```text
retailrocket-bigdata-analytics/
├── build.sbt                     # Scala 2.12.18, Spark 3.5.1 (core, sql, mllib, graphx)
├── dashboard.py                  # 6-tab Streamlit + Plotly control room
├── data/                         # Clickstream CSV datasets (events.csv, demo scenarios)
├── mapreduce/
│   ├── EventCountJob.java        # Global event-type MapReduce counter + Combiner
│   └── ItemEventCountJob.java    # Composite (itemid, event) MapReduce counter + Combiner
├── src/main/scala/ecommerce/
│   ├── Event.scala               # Fault-tolerant CSV parser
│   ├── RddAnalytics.scala        # Funnel, hourly traffic, and item conversion RDD jobs
│   ├── PurchasePrediction.scala  # Temporal holdout feature engineering + Logistic Regression
│   └── ItemGraphAnalysis.scala   # Co-view graph construction + PageRank + Connected Components
├── scripts/
│   ├── 01_hdfs_setup.sh          # HDFS ingestion & fsck block verification
│   ├── 02_run_mapreduce.sh       # Java compilation, JAR packaging & MapReduce execution
│   ├── 03_run_spark.sh           # sbt packaging & spark-submit execution
│   └── 04_run_local_no_hdfs.sh   # Local standalone Spark execution mode
└── docs/screenshots/             # 01_architecture.png … 06_hdfs_partitions.png
```

---

<div align="center">

**Amrita School of Engineering, Bengaluru** · Amrita Vishwa Vidyapeetham

</div>
