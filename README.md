
# Smart Logistics Big Data System

This guide provides the end-to-end steps to deploy the historical analysis (Batch) and real-time monitoring (Streaming) layers.

## 1. Environment & Infrastructure Setup

Before starting, ensure Docker is running. This project utilizes a containerized cluster of Kafka, Spark, and Hadoop (HDFS).

**Start the Cluster:**
```bash
docker compose up -d
```

**Initialize HDFS & Data Upload:**
Run the upload script to move the CSV data into the Hadoop ecosystem and sync Spark files.
```bash
cd hdfs
chmod +x upload_to_hdfs.sh
./upload_to_hdfs.sh
```

---

## 2. Part A: Batch Layer Deployment (Historical Analysis)

The batch layer consists of four Spark jobs executed on the Spark Master node.

### Step 1: Ingest and Validate
```bash
docker exec -it spark-master spark-submit /spark/batch_01_ingest.py
```

### Step 2: Run Analytical Jobs
Execute these to generate historical insights:

**Asset Utilization:**
```bash
docker exec -it spark-master spark-submit /spark/batch_02_asset_utilization.py
```

**Delay Reasons:**
```bash
docker exec -it spark-master spark-submit /spark/batch_03_top_delay_reasons.py
```

**Route Ranking:**
```bash
docker exec -it spark-master spark-submit /spark/batch_04_route_ranking.py
```

> **Note:** Results are stored in Parquet format at `hdfs://namenode:9000/logistics/output`.

---

## 3. Part B: Streaming Layer Deployment (Real-Time Analysis)

This layer handles live events and requires two terminal sessions.

### Step 1: Initialize the Flink Processor
Navigate to the streaming folder:
```bash
cd ../streaming
```

Start Flink:
```bash
python flink_stream_job.py
```
*This listens for "Heavy Traffic" and calculates 5-minute waiting averages.*

### Step 2: Start the Live Simulation
Open a **NEW Terminal**.

Navigate to streaming folder:
```bash
cd streaming
```

Run Producer:
```bash
python kafka_producer.py
```

---

## 4. System Monitoring & Unified Results

| Component | Visualization / Log Location | Insight Derived |
| :--- | :--- | :--- |
| **Historical Trends** | HDFS `/logistics/output` | Identifies top 5 delay reasons and underutilized assets. |
| **Route Rankings** | HDFS `/logistics/output/route_ranking` | Ranks the top 10 most congested GPS coordinates. |
| **Real-time Alerts** | Flink Console / `traffic_alerts.log` | Immediate detection of "Heavy Traffic" for active assets. |
| **Live Windows** | Flink Console | 5-minute rolling average of vehicle waiting times. |

---

## 5. Summary of Technical Architecture

*   **Storage:** HDFS (Hadoop Distributed File System) for persistence.
*   **Processing:** Apache Spark (Batch) & Apache Flink (Streaming).
*   **Ingestion:** Apache Kafka for decoupled message delivery.
*   **Logic:** Multi-stage PySpark transformation and Stateful PyFlink processing.

## Project Repository

All source code, including Spark batch jobs and Flink streaming logic, is hosted at:
**GitHub Link:** [https://github.com/AhmedHosary/smart-logistics-bigdata](https://github.com/AhmedHosary/smart-logistics-bigdata)
