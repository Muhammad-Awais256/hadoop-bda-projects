# Hadoop Big Data Analytics — 5 Projects Implementation

## 📌 Overview

This repository contains the implementation of 5 Big Data projects using **Hadoop HDFS + Apache Spark (PySpark)** running on a single-node Ubuntu VM (Oracle VirtualBox). All datasets were ingested into HDFS and processed using PySpark, with final outputs visualized through a deployed Streamlit dashboard.

---

## 🛠️ Hadoop + HDFS Setup Summary

- **Environment:** Ubuntu Linux (VirtualBox VM)
- **Hadoop Version:** Hadoop 3.x (Single-node cluster)
- **Storage:** HDFS (`hdfs://localhost:9000`)
- **Processing Engine:** Apache Spark / PySpark 4.3.0 (on YARN / `local[*]`)
- **Java Version:** OpenJDK 17
- **Python Environment:** Virtual environment (`pyspark_env`)
- **HDFS Daemons Running:** NameNode, DataNode, SecondaryNameNode, ResourceManager, NodeManager

### HDFS Data Ingestion

All project datasets were uploaded to `/bda/input` in HDFS:

| File | Project | Size |
|------|---------|------|
| `ad_data_1000000.csv` | Ad Budget Optimizer | ~85 MB |
| `ad_data_10000000.csv` | Ad Budget Optimizer | ~854 MB |
| `sentiment_raw_comments.csv` | Sentiment Project | ~609 KB |
| `pakistan_comments.csv` | Pakistan Social Audience | ~35 KB |
| `pakistan_posts.csv` | Pakistan Social Audience | ~1.8 KB |
| `X_train.parquet`, `X_test.parquet`, `y_train.parquet`, `y_test.parquet` | XAI Project | ~25 KB total |
| `cleaned_diabetes.parquet`, `nlp_processed.parquet`, `symptom_features.parquet` | XAI Project | ~33 KB total |
| `videos.csv`, `schedules.csv` | Product Video Scheduler | ~221 B |

---

## 📂 Implemented Projects (5)

### 1. Ad Budget Optimizer
- **Script:** `6_spark_analysis_hdfs.py`
- **Processing:** Platform-wise aggregation (impressions, clicks, spend, conversions, revenue) and KPI computation (CTR, CPC, CPA, CVR, ROAS) using PySpark.
- **Output:** `spark_summary.csv`

### 2. Sentiment Project
- **Script:** `sentiment_spark.py`
- **Processing:** Comment sentiment classification (Positive / Negative / Neutral) using PySpark UDF with TextBlob, plus channel-wise summary.
- **Output:** `sentiment_results_hdfs.csv`

### 3. Pakistan Social Audience & Campaign Intelligence Engine (Clustering Based)
- **Script:** `pakistan_cluster_spark.py`
- **Processing:** Text clustering using PySpark MLlib — Tokenizer, HashingTF, IDF, and KMeans (k=7).
- **Output:** `pakistan_clusters_hdfs.csv`

### 4. Product Video Scheduler
- **Script:** `scheduler_spark.py`
- **Processing:** Reading SQLite-exported video and schedule data from HDFS via PySpark and generating summary statistics.
- **Output:** `scheduler_summary_hdfs.txt`

### 5. XAI Project (Explainable AI)
- **Script:** `xai_spark.py`
- **Processing:** Reading processed Parquet datasets (`X_train`, `X_test`, `y_train`, `y_test`) from HDFS via PySpark and generating dataset summary.
- **Output:** `xai_summary_hdfs.txt`

---

## ⚙️ Master Pipeline Script

`master_hadoop_pipeline.sh` runs all 5 projects sequentially on Hadoop + PySpark in a single command:

```bash
bash ~/bda_temp/master_hadoop_pipeline.sh
