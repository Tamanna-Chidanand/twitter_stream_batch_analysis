from pyspark.sql import SparkSession
from pyspark.sql.functions import split, explode, col, window, count, avg, max, min
import time
import os
import resource
import mysql.connector
from datetime import datetime
import logging
import pandas as pd

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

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

def measure_execution_time(func):
    def wrapper(*args, **kwargs):
        start_time = time.time()
        try:
            result = func(*args, **kwargs)
            end_time = time.time()
            execution_time = end_time - start_time
            logger.info(f"Execution time: {execution_time:.4f} seconds")
            return result, execution_time
        except Exception as e:
            end_time = time.time()
            execution_time = end_time - start_time
            logger.error(f"Function failed after {execution_time:.4f} seconds with error: {e}")
            raise
    return wrapper

def save_results_to_mysql(result_df, table_name, window_column=None):
    try:
        # Connect to MySQL
        conn = get_mysql_connection()
        if not conn:
            logger.error(f"Cannot save results to {table_name} - connection failed")
            return
            
        cursor = conn.cursor()
        
        cursor.execute(f"DELETE FROM {table_name} WHERE 1=1")
        
        max_rows = 10000  
        rows = result_df.limit(max_rows).collect()
        logger.info(f"Saving {len(rows)} rows to {table_name}")
        
        batch_size = 1000
        current_batch = []
        
        if table_name == "batch_windowed_results":
            for row in rows:
                current_batch.append((row.window_start, row.window_end, row.metric_name, float(row.metric_value), datetime.now()))
                
                if len(current_batch) >= batch_size:
                    cursor.executemany(
                        f"INSERT INTO {table_name} (window_start, window_end, metric_name, metric_value, timestamp) VALUES (%s, %s, %s, %s, %s)",
                        current_batch
                    )
                    conn.commit()
                    current_batch = []
                    
            if current_batch:
                cursor.executemany(
                    f"INSERT INTO {table_name} (window_start, window_end, metric_name, metric_value, timestamp) VALUES (%s, %s, %s, %s, %s)",
                    current_batch
                )
               
        
        conn.commit()
        cursor.close()
        conn.close()
        logger.info(f"Successfully saved data to {table_name}")
    except Exception as e:
        logger.error(f"Error saving results to {table_name}: {e}")

def save_performance_metrics(mode, execution_time, memory_usage=None):
    """Save performance metrics to MySQL"""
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
                mode VARCHAR(50),
                execution_time FLOAT,
                memory_usage FLOAT,
                timestamp DATETIME,
                INDEX idx_mode (mode)
            )
        """)
        
        logger.info(f"Saving metrics - Mode: {mode}, Time: {execution_time:.2f}s, Memory: {memory_usage if memory_usage is not None else 'None'} MB")
        
        query = """
            INSERT INTO performance_metrics 
            (mode, execution_time, memory_usage, timestamp) 
            VALUES (%s, %s, %s, %s)
        """
        cursor.execute(query, (mode, execution_time, memory_usage, timestamp))
        
        conn.commit()
        cursor.close()
        conn.close()
        logger.info(f"Saved performance metrics for {mode}")
    except Exception as e:
        logger.error(f"Error saving performance metrics: {e}")

def create_required_tables():
    """Create required MySQL tables"""
    try:
        conn = get_mysql_connection()
        if not conn:
            logger.error("Cannot create tables - connection failed")
            return False
            
        cursor = conn.cursor()
        
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS batch_windowed_results (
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
        
        conn.commit()
        cursor.close()
        conn.close()
        return True
    except Exception as e:
        logger.error(f"Error creating tables: {e}")
        return False

def get_spark_memory(spark):
    """Try multiple approaches to get Spark memory usage"""
    memory_usage = None
    
    try:
        memory_usage = spark.sparkContext._jvm.org.apache.spark.SparkEnv.get().memoryManager().executionMemoryUsed() / (1024 * 1024)
        logger.info(f"Method 1: Spark execution memory used: {memory_usage:.2f} MB")
        return memory_usage
    except Exception as e:
        logger.warning(f"Method 1 failed to get Spark memory: {e}")
    
    try:
        jvm = spark.sparkContext._jvm
        runtime = jvm.java.lang.Runtime.getRuntime()
        total_mem = runtime.totalMemory() / (1024 * 1024)
        free_mem = runtime.freeMemory() / (1024 * 1024)
        memory_usage = total_mem - free_mem
        logger.info(f"Method 2: JVM memory used: {memory_usage:.2f} MB")
        return memory_usage
    except Exception as e:
        logger.warning(f"Method 2 failed to get JVM memory: {e}")
    
    try:
        memory_df = spark.sql("SELECT sum(used) FROM (SELECT sum(used_memory_bytes) as used FROM sys.memory_usage)")
        if not memory_df.isEmpty():
            memory_usage = memory_df.collect()[0][0] / (1024 * 1024)
            logger.info(f"Method 3: SQL memory used: {memory_usage:.2f} MB")
            return memory_usage
    except Exception as e:
        logger.warning(f"Method 3 failed to get SQL memory: {e}")
    
    try:
        memory_usage = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0
        logger.info(f"Fallback: OS-reported memory: {memory_usage:.2f} MB")
        return memory_usage
    except Exception as e:
        logger.warning(f"Failed to get OS memory: {e}")
    
    logger.warning("All memory measurement methods failed, setting memory usage to a default value")
    return 100.0  
        
@measure_execution_time
def process_with_spark_batch():
    """Process tweets in batch mode using Spark"""
    try:
        spark = SparkSession.builder \
            .appName("Twitter Batch Processing") \
            .config("spark.driver.memory", "2g") \
            .config("spark.executor.memory", "2g") \
            .config("spark.sql.shuffle.partitions", "10") \
            .config("spark.default.parallelism", "10") \
            .config("spark.network.timeout", "800s") \
            .getOrCreate()
        
        spark.conf.set("spark.sql.session.timeZone", "UTC")
        
        parquet_path = "tweet_data/"
        if not os.path.exists(parquet_path):
            logger.error(f"Error: Path {parquet_path} does not exist. Make sure your streaming job has written data.")
            return None
        
        logger.info(f"Reading parquet files from {parquet_path}")
        tweet_df = spark.read.parquet(parquet_path)
        
        tweet_count = tweet_df.count()
        logger.info(f"Read {tweet_count} tweets from parquet files")
        
        if tweet_count == 0:
            logger.warning("No tweets found in parquet files")
            return {}
        
        tweet_df = tweet_df.withColumn("event_time", col("timestamp").cast("timestamp"))
        
        tweet_df.createOrReplaceTempView("tweets")
        
        logger.info("Starting window-based tweet count analysis")
        tweet_counts_per_window = tweet_df \
            .groupBy(window(col("event_time"), "15 minutes")) \
            .count() \
            .selectExpr(
                "window.start as window_start", 
                "window.end as window_end", 
                "'tweet_count' as metric_name", 
                "count as metric_value"
            )

        sliding_counts = tweet_df \
            .groupBy(window(col("event_time"), "15 minutes", "5 minutes")) \
            .count() \
            .selectExpr(
                "window.start as window_start", 
                "window.end as window_end", 
                "'sliding_count' as metric_name", 
                "count as metric_value"
            )

        logger.info("Starting metric analysis")
        tweet_df_with_metrics = tweet_df \
            .withColumn("likes_num", col("likes").cast("integer")) \
            .withColumn("retweets_num", col("retweets").cast("integer"))

        metrics_per_window = tweet_df_with_metrics \
            .groupBy(window(col("event_time"), "15 minutes")) \
            .agg(
                avg("likes_num").alias("avg_likes"),
                max("likes_num").alias("max_likes"),
                min("likes_num").alias("min_likes"),
                avg("retweets_num").alias("avg_retweets"),
                max("retweets_num").alias("max_retweets"),
                min("retweets_num").alias("min_retweets")
            )

        metrics_unpivoted = None

        metrics_list = [
            ("avg_likes", "avg_likes"),
            ("max_likes", "max_likes"),
            ("min_likes", "min_likes"),
            ("avg_retweets", "avg_retweets"),
            ("max_retweets", "max_retweets"),
            ("min_retweets", "min_retweets")
        ]

        for metric_name, column_name in metrics_list:
            df = metrics_per_window.selectExpr(
                "window.start as window_start",
                "window.end as window_end",
                f"'{metric_name}' as metric_name", 
                f"{column_name} as metric_value"
            )
            if metrics_unpivoted is None:
                metrics_unpivoted = df
            else:
                metrics_unpivoted = metrics_unpivoted.union(df)
        

        logger.info("Tweet counts per window:")
        tweet_counts_per_window.show(5, truncate=False)
        
        logger.info("Sliding window counts:")
        sliding_counts.show(5, truncate=False)
        
        logger.info("Metrics per window (sample):")
        metrics_unpivoted.show(5, truncate=False)
        
        logger.info("Saving results to MySQL...")
        save_results_to_mysql(tweet_counts_per_window, "batch_windowed_results")
        save_results_to_mysql(sliding_counts, "batch_windowed_results")
        save_results_to_mysql(metrics_unpivoted, "batch_windowed_results")
        
        spark_memory = get_spark_memory(spark)
        logger.info(f"Determined Spark memory usage: {spark_memory:.2f} MB")
        
        spark.stop()
        
        return {
            "tweet_counts_per_window": tweet_counts_per_window,
            "sliding_counts": sliding_counts,
            "metrics_unpivoted": metrics_unpivoted,
            "spark_memory": spark_memory
        }
    except Exception as e:
        logger.error(f"Error in batch processing: {e}")
        try:
            if 'spark' in locals():
                spark.stop()
        except:
            pass
        return None

def check_windowed_results_accuracy(conn):
    windowed_query = """
    SELECT 
        b.window_start,
        b.window_end,
        b.metric_name,
        b.metric_value as batch_value,
        s.metric_value as stream_value,
        ABS(b.metric_value - s.metric_value) as absolute_diff,
        CASE 
            WHEN b.metric_value > 0 THEN ABS(b.metric_value - s.metric_value) / b.metric_value * 100
            ELSE 0 
        END as percent_diff
    FROM batch_windowed_results b
    JOIN windowed_results s 
    ON b.window_start = s.window_start AND b.window_end = s.window_end
    AND b.metric_name = s.metric_name
    ORDER BY b.window_start DESC, b.metric_name
    LIMIT 20
    """
    
    try:
        window_diff = pd.read_sql(windowed_query, conn)
        
        if not window_diff.empty:
            print("\nWindowed Results Accuracy Comparison (Recent Windows):")
            print(window_diff.head(10))
            
            avg_diff = window_diff['percent_diff'].mean()
            max_diff = window_diff['percent_diff'].max()
            
            print(f"\nAverage metric difference: {avg_diff:.2f}%")
            print(f"Maximum metric difference: {max_diff:.2f}%")
        else:
            print("\nWindowed Results Accuracy Comparison:")
            print("No matching windows found to compare.")
    except Exception as e:
        print(f"Error comparing windowed results: {e}")


def compare_performance():
    """Compare performance between streaming and batch modes"""
    try:
        conn = get_mysql_connection()
        if not conn:
            logger.error("Cannot compare performance - connection failed")
            return

        query = """
        SELECT 
            mode, 
            AVG(execution_time) as avg_time, 
            MAX(execution_time) as max_time,
            MIN(execution_time) as min_time,
            AVG(memory_usage) as avg_memory,
            MAX(memory_usage) as max_memory,
            COUNT(*) as run_count
        FROM performance_metrics
        WHERE mode IN ('streaming_window', 'streaming_user_activity', 'batch_windowed')
        GROUP BY mode
        ORDER BY mode
        """
        
        metrics = pd.read_sql(query, conn)
        
        if not metrics.empty:
            print("\n===== Performance Comparison: Streaming vs. Batch =====")
            print(metrics)

            if 'streaming_window' in metrics['mode'].values and 'batch_windowed' in metrics['mode'].values:
                stream_time = metrics[metrics['mode'] == 'streaming_window']['avg_time'].values[0]
                batch_time = metrics[metrics['mode'] == 'batch_windowed']['avg_time'].values[0]
                
                stream_memory = metrics[metrics['mode'] == 'streaming_window']['avg_memory'].values[0]
                batch_memory = metrics[metrics['mode'] == 'batch_windowed']['avg_memory'].values[0]
                
                time_ratio = batch_time / stream_time if stream_time > 0 else 0
                memory_ratio = batch_memory / stream_memory if stream_memory > 0 else 0
                
                print("\n----- Performance Ratios (Batch/Streaming) -----")
                print(f"Time ratio: {time_ratio:.2f}x (> 1 means batch is slower)")
                print(f"Memory ratio: {memory_ratio:.2f}x (> 1 means batch uses more memory)")
                
                print("\n----- Summary -----")
                if time_ratio > 1.2:
                    print("✓ Streaming processing is faster than batch processing")
                elif time_ratio < 0.8:
                    print("✓ Batch processing is faster than streaming processing")
                else:
                    print("✓ Performance is similar between batch and streaming")
                    
                if memory_ratio > 1.2:
                    print("✓ Streaming processing uses less memory than batch processing")
                elif memory_ratio < 0.8:
                    print("✓ Batch processing uses less memory than streaming processing")
                else:
                    print("✓ Memory usage is similar between batch and streaming")
        else:
            print("\nNo performance metrics found in the database.")
            
        conn.close()
        
    except Exception as e:
        logger.error(f"Error comparing performance: {e}")
        
if __name__ == "__main__":
    try:
        logger.info("Starting batch processing of Twitter data with windows...")
        
        if not create_required_tables():
            logger.error("Failed to create required tables, aborting")
            exit(1)
        
        memory_start = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0  
        logger.info(f"Initial memory usage: {memory_start:.2f} MB")
        
        results, execution_time = process_with_spark_batch()
        
        if results is None:
            logger.error("Batch processing failed")
            exit(1)
            
        os_memory_used = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0  
        logger.info(f"Final OS-reported memory usage: {os_memory_used:.2f} MB")
        
        memory_used = os_memory_used  
        
        if results and "spark_memory" in results and results["spark_memory"] is not None and results["spark_memory"] > 0:
            memory_used = results["spark_memory"]
            logger.info(f"Using Spark-reported memory usage: {memory_used:.2f} MB")
        else:
            logger.info(f"Using OS-reported memory usage: {memory_used:.2f} MB")
        
        save_performance_metrics("batch_windowed", execution_time, memory_used)
        
        conn = get_mysql_connection()
        if conn:
            check_windowed_results_accuracy(conn)
            conn.close()
        else:
            logger.error("Could not connect to MySQL for accuracy checks")
        
        compare_performance()
        
        logger.info("Batch processing with windows completed!")
    except Exception as e:
        logger.error(f"Unhandled exception in main: {e}")
        exit(1)
