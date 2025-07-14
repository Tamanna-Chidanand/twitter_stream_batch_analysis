# Twitter Streaming Analysis using Apache Kafka and Apache Spark

This project implements a real-time and batch data processing pipeline for Twitter data. It uses **Apache Kafka** to simulate Twitter streaming, **Apache Spark** for both streaming and batch processing, and **MySQL** for storing analytical results. The system is designed to compare the effectiveness of streaming vs. batch processing in a data-driven environment.

---

## Objectives

- Implement a real-time data processing pipeline using Kafka and Spark Streaming.
- Perform batch analytics on stored data using Spark.
- Store results and performance metrics in a relational database (MySQL).
- Compare performance, latency, and usability of streaming vs. batch mode processing.

---

## Tech Stack

- **Apache Kafka** – Distributed streaming platform (real-time ingestion)
- **Apache Spark** – Distributed processing (streaming & batch modes)
- **MySQL** – Persistent storage for results and metrics
- **Python** – Core scripting language (Kafka producer & Spark jobs)
- **pyspark**, **kafka-python**, **mysql-connector-python**

---

## Installation & Setup

### 1. Install Kafka & Zookeeper
Download and extract binaries from [Apache Kafka](https://kafka.apache.org/downloads).

```bash
# Start Zookeeper
bin/zookeeper-server-start.sh config/zookeeper.properties

# Start Kafka server
bin/kafka-server-start.sh config/server.properties

# Create Kafka topics
bin/kafka-topics.sh --create --topic tweets_topic --bootstrap-server localhost:9092
```

### 2. Install Apache Spark
Download Spark from [spark.apache.org](https://spark.apache.org/downloads), extract and set environment variables:
```bash
export SPARK_HOME=/path/to/spark
export PATH=$PATH:$SPARK_HOME/bin
```

### 3. Install MySQL
Set up a local MySQL server and create a database:
```sql
CREATE DATABASE twitter_data;
```

Create required tables like `tweets`, `stream_results_hashtags`, `stream_results_users`, and `performance_metrics`.

### 4. Install Python dependencies
```bash
pip install kafka-python pyspark mysql-connector-python
```

---

## Input Dataset

**Source**: Kaggle Twitter Dataset  
**Structure**:
- `tweet_id`
- `username`
- `text`
- `retweets`
- `likes`
- `timestamp`

Used for simulating real-time tweet streams and for batch-mode processing.

---

## Streaming Mode Experiment

### Description:
- Tweets from the dataset are sent into a Kafka topic using a Python producer.
- Spark Streaming reads from `tweets_topic` in micro-batches.
- Tweets are parsed and analyzed in real-time.

### Processing Includes:
- **Hashtag counting** → stored in `stream_results_hashtags`
- **User tweet aggregation** → stored in `stream_results_users`
- **Execution metrics** → stored in `performance_metrics`
- Tweets are also saved as `.parquet` for later batch processing.

### Output:
- Live trending hashtags and active users displayed in console.
- Results persisted in MySQL.
- Performance insights such as batch duration and memory usage recorded.

---

## Batch Mode Experiment

### Description:
- Spark processes previously saved `.parquet` files from streaming output.
- Analyzes the complete dataset in one go.

### Analysis Includes:
- Most frequent hashtags
- Number of tweets per user
- Average likes and retweets
- Batch execution metrics (runtime, memory usage)


