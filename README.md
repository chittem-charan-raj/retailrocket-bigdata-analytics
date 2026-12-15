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
