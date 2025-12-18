# 🚀 Real-time Crypto Data System (End-to-End Big Data Project)

## 📖 Project Overview
This project demonstrates a comprehensive Big Data pipeline designed to ingest, process, and visualize cryptocurrency market data in real-time.

The system fetches live data from 5 major exchanges (**Binance, Coinbase, Kraken, KuCoin, CoinGecko**), streams it through a message broker, processes it using distributed computing, stores it in a NoSQL database, and visualizes market trends on a dynamic dashboard.

---

## 🔄 Project Evolution: Version 1 vs. Version 2

This repository marks a significant milestone in optimizing data engineering workflows. Below is the comparison between the initial implementation and the current upgraded version.

### 🔻 Version 1 (Legacy)
* **Architecture:** Standard Kafka setup requiring **Zookeeper** (heavy resource consumption).
* **Process:** Manual execution. Users had to manually trigger Spark Jobs inside containers.
* **Latency:** Higher latency due to unoptimized processing logic.
* **Complexity:** Configuration was bulky, prone to "Connection Refused" errors, and difficult to scale.

### ⚡ Version 2 (Current Upgrade)
* **Architecture:** **Kafka KRaft Mode** (Zookeeper-less). Removes dependency on Zookeeper, significantly reducing boot time and RAM usage.
* **Automation:** **Fully Automated Pipeline**. A dedicated `spark-job-submitter` service automatically deploys streaming jobs upon container startup.
* **Data Quality:** Enhanced schema validation and handling of multi-source data streams (merging data from 5 different APIs).
* **Visualization:** Advanced Grafana techniques (Data Merging & Partitioning) to handle multi-frame time-series data effectively.

---

## 🏗️ System Architecture

```mermaid
graph LR
    A[Public APIs] -->|JSON| B(Python Producer)
    B -->|Push Data| C{Kafka Cluster}
    C -->|Stream| D[Spark Streaming]
    D -->|Process & Transform| E[(Cassandra DB)]
    E -->|Query| F[Grafana Dashboard]
