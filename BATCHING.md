# Smart Logistics Big Data – Batch Processing Layer

## Project Overview
This project implements the **Batch Processing Layer** of a Smart Logistics
Big Data pipeline using **Apache Spark** and **Hadoop HDFS**.

The batch layer performs historical analytics on logistics data to compute
long-term performance metrics.

---

## Technologies Used
- Apache Spark (Standalone Mode)
- Hadoop HDFS
- Docker & Docker Compose
- Python (PySpark)

---

## Dataset
**Smart Logistics Supply Chain Dataset** (Kaggle)

Key Features Used:
- Asset_ID
- Asset_Utilization
- Logistics_Delay
- Logistics_Delay_Reason
- Waiting_Time
- Latitude, Longitude

---

## Resource Management Choice
**Spark Standalone Mode** was selected instead of YARN to reduce system
complexity and ensure stable execution in a containerized environment.
This choice fully satisfies the project requirements.

---

## Batch Analytics Implemented

### 1. Data Ingestion
- CSV data loaded from HDFS into a Spark DataFrame.

### 2. Asset Utilization Score
- Average Asset Utilization per Asset_ID
- Total delay count per Asset_ID

### 3. Top Delay Reasons
- Top 5 most frequent Logistics_Delay_Reason values

### 4. Route Performance Ranking
- Top 10 geographic regions (Latitude/Longitude)
- Ranked by average Waiting_Time using Spark Window Functions

### 5. Result Storage
- All results stored back to HDFS in **Parquet format**

---

## HDFS Paths
- Input: `/logistics/input/smart_logistics.csv`
- Output: `/logistics/output/`

---

## How to Run

### Start Services
```bash
docker-compose up -d

---

###Copy Spark Code into Container
```bash
sudo docker cp spark spark-master:/spark

---

###Run Batch Pipeline (All Jobs)
```bash
bash run_batch_pipeline.sh -i all

---

###Run Individual Jobs

```bash
bash run_batch_pipeline.sh -i ingest
bash run_batch_pipeline.sh -i asset_utilization
bash run_batch_pipeline.sh -i top_delay_reasons
bash run_batch_pipeline.sh -i route_ranking

---

###UI Links
HDFS NameNode UI: http://localhost:9870

Spark Master UI: http://localhost:8080

