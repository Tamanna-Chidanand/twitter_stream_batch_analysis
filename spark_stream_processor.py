from pyspark.sql import SparkSession
from pyspark.sql.functions import explode, split, col, from_json
from pyspark.sql.types import StructType, StringType
import time
import resource
import mysql.connector
from datetime import datetime

# Function to save performance metrics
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

def save_streaming_results(batch_df, batch_id):
    """Save streaming results to MySQL for comparison"""
    try:
        # Convert batch DataFrame to pandas
        hashtag_counts_pd = batch_df.toPandas()
        
        if not hashtag_counts_pd.empty:
            # Connect to MySQL
            conn = mysql.connector.connect(
                host="localhost",
                user="your_username",
                password="your_password",
                database="twitter_data"
            )
            cursor = conn.cursor()
            
            # Save hashtag counts
            for index, row in hashtag_counts_pd.iterrows():
                # Use REPLACE to update existing entries
                cursor.execute("""
                    REPLACE INTO stream_results_hashtags (hashtag, count, timestamp)
                    VALUES (%s, %s, %s)
                """, (row['word'], row['count'], datetime.now()))
            
            conn.commit()
            conn.close()
    except Exception as e:
        print(f"Error saving streaming results: {e}")

def process_batch(batch_df, batch_id):
    # Start time for performance tracking
    start_time = time.time()
    memory_before = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    
    # Process the batch (example)
    batch_df.show()
    batch_count = batch_df.count()
    
    # Save results for comparison
    save_streaming_results(batch_df, batch_id)
    
    # Calculate performance metrics
    end_time = time.time()
    execution_time = end_time - start_time
    memory_after = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    memory_used = (memory_after - memory_before) / 1024  # Convert KB to MB
    
    print(f"Batch {batch_id}: Processed {batch_count} records in {execution_time:.4f} seconds")
    print(f"Memory used: {memory_used:.2f} MB")
    
    # Save metrics
    save_performance_metrics("streaming", execution_time, memory_used)

def main():
    # Create the Spark session
    spark = SparkSession.builder \
        .appName("KafkaSparkStreaming") \
        .getOrCreate()
    
    # Define the schema for the incoming JSON messages
    schema = StructType() \
        .add("tweet_id", StringType()) \
        .add("username", StringType()) \
        .add("text", StringType()) \
        .add("retweets", StringType()) \
        .add("likes", StringType()) \
        .add("timestamp", StringType())
    
    # Read the data from Kafka
    raw_df = spark \
        .readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", "localhost:9092") \
        .option("subscribe", "tweets_topic") \
        .load()
    
    # Extract the JSON string from Kafka message
    value_df = raw_df.selectExpr("CAST(value AS STRING) as json")
    
    # Parse the JSON string using the defined schema
    json_parsed_df = value_df.select(from_json(col("json"), schema).alias("data")).select("data.*")
    
    # Save parsed tweets to disk for batch processing
    json_parsed_df.writeStream \
        .format("parquet") \
        .option("path", "tweet_data/") \
        .option("checkpointLocation", "checkpoints/parsed_tweets") \
        .start()
    
    # Extract words from the tweet text
    hashtags_df = json_parsed_df.select(split(col("text"), " ").alias("words"))
    
    # Extract and count hashtags
    hashtag_counts = hashtags_df.select(explode(col("words")).alias("word")) \
        .filter(col("word").startswith("#")) \
        .groupBy("word") \
        .count()
    
    # Output the result to console and track performance
    query = hashtag_counts \
        .writeStream \
        .outputMode("complete") \
        .format("console") \
        .foreachBatch(process_batch) \
        .start()
    
    # Create count by user stream
    user_counts = json_parsed_df.groupBy("username").count()
    
    # Start user counts stream
    user_query = user_counts \
        .writeStream \
        .outputMode("complete") \
        .format("console") \
        .start()
    
    query.awaitTermination()
    user_query.awaitTermination()

if __name__ == "__main__":
    # Create required tables
    conn = mysql.connector.connect(
        host="localhost",
        user="user",
        password="password",
        database="twitter_data"
    )
    cursor = conn.cursor()
    
    # Create tables for analysis results if they don't exist
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS stream_results_hashtags (
            hashtag VARCHAR(255) PRIMARY KEY,
            count INT,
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
    
    # Create performance metrics table
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS performance_metrics (
            id INT AUTO_INCREMENT PRIMARY KEY,
            mode VARCHAR(20),
            execution_time FLOAT,
            memory_usage FLOAT,
            timestamp DATETIME
        )
    """)
    
    conn.commit()
    conn.close()
    
    main()
