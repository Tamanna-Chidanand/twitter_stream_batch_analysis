import time
import os
import resource
import mysql.connector
import pandas as pd
from datetime import datetime
from pyspark.sql import SparkSession
from pyspark.sql.functions import split, explode, col

# Function to measure execution time
def measure_execution_time(func):
    def wrapper(*args, **kwargs):
        start_time = time.time()
        result = func(*args, **kwargs)
        end_time = time.time()
        execution_time = end_time - start_time
        print(f"Execution time: {execution_time:.4f} seconds")
        return result, execution_time
    return wrapper

def save_results_to_mysql(result_df, table_name):
    """Save analysis results to MySQL"""
    conn = mysql.connector.connect(
        host="localhost",
        user="user",
        password="password",
        database="twitter_data"
    )
    cursor = conn.cursor()
    
    # Delete previous results for this batch run
    cursor.execute(f"DELETE FROM {table_name}")
    
    # Insert new results
    for row in result_df.collect():
        if table_name == "batch_results_hashtags":
            cursor.execute(
                f"INSERT INTO {table_name} (hashtag, count, timestamp) VALUES (%s, %s, %s)",
                (row.word, row.count, datetime.now())
            )
        elif table_name == "batch_results_users":
            cursor.execute(
                f"INSERT INTO {table_name} (username, tweet_count, timestamp) VALUES (%s, %s, %s)",
                (row.username, row.tweet_count, datetime.now())
            )
    
    conn.commit()
    conn.close()

def save_performance_metrics(mode, execution_time, memory_usage=None):
    """Save performance metrics to MySQL"""
    timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    
    # Connect to MySQL
    conn = mysql.connector.connect(
        host="localhost",
        user="user",
        password="password",
        database="twitter_data"
    )
    cursor = conn.cursor()
    
    # Create table if not exists
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS performance_metrics (
            id INT AUTO_INCREMENT PRIMARY KEY,
            mode VARCHAR(20),
            execution_time FLOAT,
            memory_usage FLOAT,
            timestamp DATETIME
        )
    """)
    
    # Insert performance data
    query = """
        INSERT INTO performance_metrics 
        (mode, execution_time, memory_usage, timestamp) 
        VALUES (%s, %s, %s, %s)
    """
    cursor.execute(query, (mode, execution_time, memory_usage, timestamp))
    
    conn.commit()
    conn.close()

@measure_execution_time
def process_with_spark_batch():
    """Process tweets in batch mode using Spark"""
    # Initialize Spark Session
    spark = SparkSession.builder \
        .appName("Twitter Batch Processing") \
        .config("spark.driver.memory", "2g") \
        .getOrCreate()
    
    # Read the parquet files created by streaming job
    parquet_path = "tweet_data/"
    if not os.path.exists(parquet_path):
        print(f"Error: Path {parquet_path} does not exist. Make sure your streaming job has written data.")
        return None
    
    # Read all parquet files
    tweet_df = spark.read.parquet(parquet_path)
    
    # Register as temp view for SQL operations
    tweet_df.createOrReplaceTempView("tweets")
    
    # Same hashtag analysis as in streaming
    hashtags_df = tweet_df.select(split(col("text"), " ").alias("words"))
    hashtag_counts = hashtags_df.select(explode(col("words")).alias("word")) \
        .filter(col("word").startswith("#")) \
        .groupBy("word") \
        .count() \
        .orderBy("count", ascending=False)
    
    # User tweet count analysis
    user_counts = tweet_df.groupBy("username") \
        .count() \
        .withColumnRenamed("count", "tweet_count") \
        .orderBy("tweet_count", ascending=False)
    
    # Save results to MySQL for comparison
    save_results_to_mysql(hashtag_counts, "batch_results_hashtags")
    save_results_to_mysql(user_counts, "batch_results_users")
    
    # Show results
    print("Top 10 hashtags:")
    hashtag_counts.show(10)
    
    print("Top 5 users with most tweets:")
    user_counts.show(5)
    
    # Average likes and retweets
    avg_stats = spark.sql("""
        SELECT 
            AVG(CAST(likes AS FLOAT)) as avg_likes,
            AVG(CAST(retweets AS FLOAT)) as avg_retweets
        FROM tweets
    """)
    print("Average likes and retweets:")
    avg_stats.show()
    
    # Stop Spark session
    spark.stop()
    
    return {
        "hashtag_counts": hashtag_counts,
        "user_counts": user_counts,
        "avg_stats": avg_stats
    }

if __name__ == "__main__":
    print("Starting batch processing of Twitter data...")
    
    # Create required tables
    conn = mysql.connector.connect(
        host="localhost",
        user="user",
        password="password",
        database="twitter_data"
    )
    cursor = conn.cursor()
    
    # Create tables for analysis results
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS batch_results_hashtags (
            hashtag VARCHAR(255) PRIMARY KEY,
            count INT,
            timestamp DATETIME
        )
    """)
    
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS stream_results_hashtags (
            hashtag VARCHAR(255) PRIMARY KEY,
            count INT,
            timestamp DATETIME
        )
    """)
    
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS batch_results_users (
            username VARCHAR(255) PRIMARY KEY,
            tweet_count INT,
            timestamp DATETIME
        )
    """)
    
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS stream_results_users (
            username VARCHAR(255) PRIMARY KEY,
            tweet_count INT,
            timestamp DATETIME
        )
    """)
    
    conn.commit()
    conn.close()
    
    # Track memory usage
    memory_before = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    
    # Run batch processing and measure time
    results, execution_time = process_with_spark_batch()
    
    # Calculate memory usage (in MB)
    memory_after = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    memory_used = (memory_after - memory_before) / 1024  # Convert KB to MB
    
    print(f"Memory used: {memory_used:.2f} MB")
    
    # Save performance metrics
    save_performance_metrics("batch", execution_time, memory_used)
    
    print("Batch processing completed!")
