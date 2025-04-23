#stream_processor.py
from pyspark.sql import SparkSession
from pyspark.sql.functions import explode, split, col, from_json, count, avg, max, min, window
from pyspark.sql.types import StructType, StringType
import time
import resource
import mysql.connector
from datetime import datetime
import logging
import os
import json

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

os.makedirs("output_files", exist_ok=True)
os.makedirs("output_files/streaming", exist_ok=True)

def get_mysql_connection():
    try:
        return mysql.connector.connect(
            host="localhost",
            user="user",
            password="password",
            database="twitter_data",
            connect_timeout=10 
        )
    except mysql.connector.Error as err:
        logger.error(f"MySQL Connection Error: {err}")
        return None

# Function to save performance metrics
def save_performance_metrics(mode, execution_time, memory_usage=None):
    timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    
    try:
        conn = get_mysql_connection()
        if not conn:
            logger.error("Cannot save performance metrics - connection failed")
            return
            
        cursor = conn.cursor()

        cursor.execute("""
            CREATE TABLE IF NOT EXISTS performance_metrics (
                id INT AUTO_INCREMENT PRIMARY KEY,
                mode VARCHAR(20),
                execution_time FLOAT,
                memory_usage FLOAT,
                timestamp DATETIME
            )
        """)

        query = """
            INSERT INTO performance_metrics 
            (mode, execution_time, memory_usage, timestamp) 
            VALUES (%s, %s, %s, %s)
        """
        cursor.execute(query, (mode, execution_time, memory_usage, timestamp))
        
        conn.commit()
        cursor.close()
        conn.close()
    except Exception as e:
        logger.error(f"Error saving performance metrics: {e}")

def save_window_results(batch_df, batch_id):
    try:
        if batch_df.isEmpty():
            logger.info(f"Batch {batch_id} is empty. Skipping.")
            return
           
        windowed_data = batch_df.limit(1000).toPandas() 
        
        filename = f"output_files/streaming/window_results_batch_{batch_id}_{datetime.now().strftime('%Y%m%d_%H%M%S')}.json"
        with open(filename, 'w') as file:
            json_data = windowed_data.to_dict(orient='records')
            for record in json_data:
                if 'window_start' in record and record['window_start'] is not None:
                    record['window_start'] = str(record['window_start'])
                if 'window_end' in record and record['window_end'] is not None:
                    record['window_end'] = str(record['window_end'])
            
            json.dump(json_data, file, indent=2)
        logger.info(f"Saved window results to file: {filename}")
        
        if not windowed_data.empty:
            conn = get_mysql_connection()
            if not conn:
                logger.error("Cannot save window results - connection failed")
                return
                
            cursor = conn.cursor()

            cursor.execute("""
                CREATE TABLE IF NOT EXISTS windowed_results (
                    id INT AUTO_INCREMENT PRIMARY KEY,
                    window_start TIMESTAMP,
                    window_end TIMESTAMP,
                    metric_name VARCHAR(50),
                    metric_value FLOAT,
                    timestamp DATETIME,
                    INDEX idx_window (window_start, window_end),
                    INDEX idx_metric (metric_name)
                )
            """)

            values = []
            for index, row in windowed_data.iterrows():
                values.append((
                    row.get('window_start', None),
                    row.get('window_end', None),
                    row.get('metric_name', 'unknown'),
                    float(row.get('metric_value', 0)),
                    datetime.now()
                ))

            cursor.executemany("""
                INSERT INTO windowed_results 
                (window_start, window_end, metric_name, metric_value, timestamp)
                VALUES (%s, %s, %s, %s, %s)
            """, values)
            
            conn.commit()
            cursor.close()
            conn.close()
            logger.info(f"Saved {len(values)} window results for batch {batch_id}")
    except Exception as e:
        logger.error(f"Error saving window results for batch {batch_id}: {e}")



def process_window_batch(batch_df, batch_id):
    start_time = time.time()
    
    try:

        count = batch_df.count()
        logger.info(f"Window Batch {batch_id}: Processing {count} records")
        
        if count > 0:
            batch_df.show(5, truncate=False)

            save_window_results(batch_df, batch_id)

        end_time = time.time()
        execution_time = end_time - start_time
        
        memory_used = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0 
        
        logger.info(f"Window Batch {batch_id}: Processed in {execution_time:.4f} seconds")
        logger.info(f"Memory usage: {memory_used:.2f} MB")

        save_performance_metrics("streaming_window", execution_time, memory_used)
    except Exception as e:
        logger.error(f"Error in process_window_batch for batch {batch_id}: {e}")


def create_required_tables():
    """Create required MySQL tables"""
    try:
        conn = get_mysql_connection()
        if not conn:
            logger.error("Cannot create tables - connection failed")
            return False
            
        cursor = conn.cursor()
        
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS windowed_results (
                id INT AUTO_INCREMENT PRIMARY KEY,
                window_start TIMESTAMP,
                window_end TIMESTAMP,
                metric_name VARCHAR(50),
                metric_value FLOAT,
                timestamp DATETIME,
                INDEX idx_window (window_start, window_end),
                INDEX idx_metric (metric_name)
            )
        """)
        
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS performance_metrics (
                id INT AUTO_INCREMENT PRIMARY KEY,
                mode VARCHAR(20),
                execution_time FLOAT,
                memory_usage FLOAT,
                timestamp DATETIME,
                INDEX idx_mode (mode)
            )
        """)
        
        conn.commit()
        cursor.close()
        conn.close()
        return True
    except Exception as e:
        logger.error(f"Error creating tables: {e}")
        return False

def main():
    spark = SparkSession.builder \
        .appName("TwitterWindowedStreaming") \
        .config("spark.executor.memory", "2g") \
        .config("spark.driver.memory", "2g") \
        .config("spark.sql.shuffle.partitions", "10") \
        .config("spark.default.parallelism", "10") \
        .config("spark.network.timeout", "600s") \
        .config("spark.executor.heartbeatInterval", "120s") \
        .getOrCreate()
    
    logger.info("Spark session created")
    
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    
    schema = StructType() \
        .add("tweet_id", StringType()) \
        .add("username", StringType()) \
        .add("text", StringType()) \
        .add("retweets", StringType()) \
        .add("likes", StringType()) \
        .add("timestamp", StringType())
    
    raw_df = spark \
        .readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", "localhost:9092") \
        .option("subscribe", "tweets_topic") \
        .option("failOnDataLoss", "false") \
        .option("startingOffsets", "latest") \
        .option("maxOffsetsPerTrigger", 1000) \
        .load()
    
    value_df = raw_df.selectExpr("CAST(value AS STRING) as json")

    json_parsed_df = value_df.select(from_json(col("json"), schema).alias("data")).select("data.*")

    df_with_timestamp = json_parsed_df \
        .withColumn("event_time", col("timestamp").cast("timestamp"))

    tweet_save_query = df_with_timestamp.writeStream \
        .format("parquet") \
        .option("path", "tweet_data/") \
        .option("checkpointLocation", "checkpoints/parsed_tweets") \
        .trigger(processingTime='1 minute') \
        .start()
    
    logger.info("Tweet save query started")
    
    tweet_counts_per_window = df_with_timestamp \
        .groupBy(window(col("event_time"), "15 minutes")) \
        .count() \
        .selectExpr(
            "window.start as window_start", 
            "window.end as window_end", 
            "'tweet_count' as metric_name", 
            "count as metric_value"
        )

    tweet_counts_query = tweet_counts_per_window \
        .writeStream \
        .outputMode("complete") \
        .format("console") \
        .option("truncate", "false") \
        .foreachBatch(process_window_batch) \
        .trigger(processingTime='1 minute') \
        .start()
    
    logger.info("Tweet counts query started")

    sliding_counts = df_with_timestamp \
        .groupBy(window(col("event_time"), "15 minutes", "5 minutes")) \
        .count() \
        .selectExpr(
            "window.start as window_start", 
            "window.end as window_end", 
            "'sliding_count' as metric_name", 
            "count as metric_value"
        )
    
    sliding_counts_query = sliding_counts \
        .writeStream \
        .outputMode("complete") \
        .format("console") \
        .option("truncate", "false") \
        .foreachBatch(process_window_batch) \
        .trigger(processingTime='1 minute') \
        .start()
    
    logger.info("Sliding counts query started")
    
    df_with_metrics = df_with_timestamp \
        .withColumn("likes_num", col("likes").cast("integer")) \
        .withColumn("retweets_num", col("retweets").cast("integer"))

    metrics_per_window = df_with_metrics \
        .groupBy(window(col("event_time"), "15 minutes")) \
        .agg(
            avg("likes_num").alias("avg_likes"),
            max("likes_num").alias("max_likes"),
            min("likes_num").alias("min_likes"),
            avg("retweets_num").alias("avg_retweets"),
            max("retweets_num").alias("max_retweets"),
            min("retweets_num").alias("min_retweets")
        )
    
    metrics_unpivoted = metrics_per_window \
        .selectExpr(
            "window.start as window_start",
            "window.end as window_end",
            "'avg_likes' as metric_name", 
            "avg_likes as metric_value"
        ) \
        .union(
            metrics_per_window.selectExpr(
                "window.start as window_start",
                "window.end as window_end",
                "'max_likes' as metric_name", 
                "max_likes as metric_value"
            )
        ) \
        .union(
            metrics_per_window.selectExpr(
                "window.start as window_start",
                "window.end as window_end",
                "'min_likes' as metric_name", 
                "min_likes as metric_value"
            )
        ) \
        .union(
            metrics_per_window.selectExpr(
                "window.start as window_start",
                "window.end as window_end",
                "'avg_retweets' as metric_name", 
                "avg_retweets as metric_value"
            )
        ) \
        .union(
            metrics_per_window.selectExpr(
                "window.start as window_start",
                "window.end as window_end",
                "'max_retweets' as metric_name", 
                "max_retweets as metric_value"
            )
        ) \
        .union(
            metrics_per_window.selectExpr(
                "window.start as window_start",
                "window.end as window_end",
                "'min_retweets' as metric_name", 
                "min_retweets as metric_value"
            )
        )
    
    metrics_query = metrics_unpivoted \
        .writeStream \
        .outputMode("complete") \
        .format("console") \
        .option("truncate", "false") \
        .foreachBatch(process_window_batch) \
        .trigger(processingTime='1 minute') \
        .start()
    
    logger.info("Metrics query started")
    
    try:
        spark_metrics = spark.sparkContext._jvm.org.apache.spark.SparkEnv.get().memoryManager().executionMemoryUsed() / (1024 * 1024)
        logger.info(f"Spark execution memory used: {spark_metrics:.2f} MB")

        save_performance_metrics("spark_memory", 0, spark_metrics)
    except Exception as e:
        logger.error(f"Could not retrieve Spark memory metrics: {e}")

    logger.info("Waiting for queries to terminate...")
    spark.streams.awaitAnyTermination()

if __name__ == "__main__":
    try:

        if create_required_tables():
            logger.info("Required tables created successfully")
            main()
        else:
            logger.error("Failed to create required tables, aborting")
    except Exception as e:
        logger.error(f"Unhandled exception in main application: {e}")
