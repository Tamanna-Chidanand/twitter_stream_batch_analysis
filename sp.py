# stream_processor.py
from pyspark.sql import SparkSession
from pyspark.sql.functions import explode, split, col, from_json, count, avg, max, min, window
from pyspark.sql.types import StructType, StringType
import time
import resource
import mysql.connector
from datetime import datetime
import logging

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# Function to create a MySQL connection with error handling
def get_mysql_connection():
    try:
        return mysql.connector.connect(
            host="localhost",
            user="user",
            password="password",
            database="twitter_data",
            connect_timeout=10  # Add timeout to prevent hanging
        )
    except mysql.connector.Error as err:
        logger.error(f"MySQL Connection Error: {err}")
        return None

# Function to save performance metrics
def save_performance_metrics(mode, execution_time, memory_usage=None):
    """Save performance metrics to MySQL"""
    timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    
    try:
        # Connect to MySQL
        conn = get_mysql_connection()
        if not conn:
            logger.error("Cannot save performance metrics - connection failed")
            return
            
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
        cursor.close()
        conn.close()
    except Exception as e:
        logger.error(f"Error saving performance metrics: {e}")

def save_window_results(batch_df, batch_id):
    """Save windowed results to MySQL"""
    try:
        # Check if the DataFrame is empty
        if batch_df.isEmpty():
            logger.info(f"Batch {batch_id} is empty. Skipping.")
            return
            
        # Convert batch DataFrame to pandas - use collect instead for smaller batches
        windowed_data = batch_df.limit(1000).toPandas()  # Limit to avoid OOM
        
        if not windowed_data.empty:
            # Connect to MySQL
            conn = get_mysql_connection()
            if not conn:
                logger.error("Cannot save window results - connection failed")
                return
                
            cursor = conn.cursor()
            
            # Store windowed results - batch insert for efficiency
            values = []
            for index, row in windowed_data.iterrows():
                values.append((
                    row.get('window_start', None),
                    row.get('window_end', None),
                    row.get('metric_name', 'unknown'),
                    float(row.get('metric_value', 0)),
                    datetime.now()
                ))
            
            # Batch insert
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

def save_hashtag_window_results(batch_df, batch_id):
    """Save hashtag window results to MySQL"""
    try:
        # Check if the DataFrame is empty
        if batch_df.isEmpty():
            logger.info(f"Hashtag batch {batch_id} is empty. Skipping.")
            return
            
        # Convert batch DataFrame to pandas - use collect instead for smaller batches
        windowed_data = batch_df.limit(1000).toPandas()  # Limit to avoid OOM
        
        if not windowed_data.empty:
            # Connect to MySQL
            conn = get_mysql_connection()
            if not conn:
                logger.error("Cannot save hashtag results - connection failed")
                return
                
            cursor = conn.cursor()
            
            # Store hashtag windowed results - batch insert for efficiency
            values = []
            for index, row in windowed_data.iterrows():
                values.append((
                    row['window_start'],
                    row['window_end'],
                    row['word'],
                    int(row['count']),
                    datetime.now()
                ))
            
            # Batch insert using REPLACE to handle duplicates
            cursor.executemany("""
                REPLACE INTO hashtag_window_results 
                (window_start, window_end, hashtag, count, timestamp)
                VALUES (%s, %s, %s, %s, %s)
            """, values)
            
            conn.commit()
            cursor.close()
            conn.close()
            logger.info(f"Saved {len(values)} hashtag results for batch {batch_id}")
    except Exception as e:
        logger.error(f"Error saving hashtag window results for batch {batch_id}: {e}")

def process_window_batch(batch_df, batch_id):
    """Process and save windowed metrics"""
    start_time = time.time()
    
    try:
        # Display the batch - just log the count
        count = batch_df.count()
        logger.info(f"Window Batch {batch_id}: Processing {count} records")
        
        if count > 0:
            batch_df.show(5, truncate=False)
            
            # Save results
            save_window_results(batch_df, batch_id)
        
        # Calculate performance metrics
        end_time = time.time()
        execution_time = end_time - start_time
        
        # Capture total memory usage instead of the difference
        memory_used = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0  # KB to MB
        
        logger.info(f"Window Batch {batch_id}: Processed in {execution_time:.4f} seconds")
        logger.info(f"Memory usage: {memory_used:.2f} MB")
        
        # Save metrics
        save_performance_metrics("streaming_window", execution_time, memory_used)
    except Exception as e:
        logger.error(f"Error in process_window_batch for batch {batch_id}: {e}")

def process_hashtag_window_batch(batch_df, batch_id):
    """Process and save hashtag windowed metrics"""
    start_time = time.time()
    
    try:
        # Display the batch - just log the count
        count = batch_df.count()
        logger.info(f"Hashtag Window Batch {batch_id}: Processing {count} records")
        
        if count > 0:
            batch_df.show(5, truncate=False)
            
            # Save results
            save_hashtag_window_results(batch_df, batch_id)
        
        # Calculate performance metrics
        end_time = time.time()
        execution_time = end_time - start_time
        
        # Capture total memory usage instead of the difference
        memory_used = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0  # KB to MB
        
        logger.info(f"Hashtag Window Batch {batch_id}: Processed in {execution_time:.4f} seconds")
        logger.info(f"Memory usage: {memory_used:.2f} MB")
        
        # Save metrics
        save_performance_metrics("streaming_hashtag_window", execution_time, memory_used)
    except Exception as e:
        logger.error(f"Error in process_hashtag_window_batch for batch {batch_id}: {e}")

def create_required_tables():
    """Create required MySQL tables"""
    try:
        conn = get_mysql_connection()
        if not conn:
            logger.error("Cannot create tables - connection failed")
            return False
            
        cursor = conn.cursor()
        
        # Create table for window results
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
        
        # Create table for hashtag window results
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS hashtag_window_results (
                id INT AUTO_INCREMENT PRIMARY KEY,
                window_start TIMESTAMP,
                window_end TIMESTAMP,
                hashtag VARCHAR(255),
                count INT,
                timestamp DATETIME,
                INDEX idx_window (window_start, window_end),
                INDEX idx_hashtag (hashtag)
            )
        """)
        
        # Create performance metrics table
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
    # Create the Spark session with improved memory configuration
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
    
    # For better timestamp handling
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    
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
        .option("failOnDataLoss", "false") \
        .option("startingOffsets", "latest") \
        .option("maxOffsetsPerTrigger", 1000) \
        .load()
    
    # Extract the JSON string from Kafka message
    value_df = raw_df.selectExpr("CAST(value AS STRING) as json")
    
    # Parse the JSON string using the defined schema
    json_parsed_df = value_df.select(from_json(col("json"), schema).alias("data")).select("data.*")
    
    # Convert timestamp string to timestamp type for window operations
    df_with_timestamp = json_parsed_df \
        .withColumn("event_time", col("timestamp").cast("timestamp"))
    
    # Save parsed tweets to disk for batch processing
    tweet_save_query = df_with_timestamp.writeStream \
        .format("parquet") \
        .option("path", "tweet_data/") \
        .option("checkpointLocation", "checkpoints/parsed_tweets") \
        .trigger(processingTime='1 minute') \
        .start()
    
    logger.info("Tweet save query started")
    
    # -----------------------------------------------------------------------
    # 1. Count tweets within a 15-minute tumbling window (count per window)
    # -----------------------------------------------------------------------
    tweet_counts_per_window = df_with_timestamp \
        .groupBy(window(col("event_time"), "15 minutes")) \
        .count() \
        .selectExpr(
            "window.start as window_start", 
            "window.end as window_end", 
            "'tweet_count' as metric_name", 
            "count as metric_value"
        )
    
    # Output the tumbling window counts to console and save to MySQL
    tweet_counts_query = tweet_counts_per_window \
        .writeStream \
        .outputMode("complete") \
        .format("console") \
        .option("truncate", "false") \
        .foreachBatch(process_window_batch) \
        .trigger(processingTime='1 minute') \
        .start()
    
    logger.info("Tweet counts query started")
    
    # -----------------------------------------------------------------------
    # 2. Count tweets with sliding windows (5-minute slide, 15-minute window)
    # -----------------------------------------------------------------------
    sliding_counts = df_with_timestamp \
        .groupBy(window(col("event_time"), "15 minutes", "5 minutes")) \
        .count() \
        .selectExpr(
            "window.start as window_start", 
            "window.end as window_end", 
            "'sliding_count' as metric_name", 
            "count as metric_value"
        )
    
    # Output the sliding window counts
    sliding_counts_query = sliding_counts \
        .writeStream \
        .outputMode("complete") \
        .format("console") \
        .option("truncate", "false") \
        .foreachBatch(process_window_batch) \
        .trigger(processingTime='1 minute') \
        .start()
    
    logger.info("Sliding counts query started")
    
    # -----------------------------------------------------------------------
    # 3. Calculate aggregate metrics on numerical fields within windows
    # -----------------------------------------------------------------------
    # Convert numeric fields to numbers
    df_with_metrics = df_with_timestamp \
        .withColumn("likes_num", col("likes").cast("integer")) \
        .withColumn("retweets_num", col("retweets").cast("integer"))
    
    # Calculate min, max, avg within tumbling windows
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
    
    # Reshape for easier storage (unpivot)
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
    
    # Output the aggregate metrics
    metrics_query = metrics_unpivoted \
        .writeStream \
        .outputMode("complete") \
        .format("console") \
        .option("truncate", "false") \
        .foreachBatch(process_window_batch) \
        .trigger(processingTime='1 minute') \
        .start()
    
    logger.info("Metrics query started")
    
    # -----------------------------------------------------------------------
    # 4. Group by hashtags within windows
    # -----------------------------------------------------------------------
    # Extract words from the tweet text
    words_df = df_with_timestamp.select(
        col("event_time"),
        explode(split(col("text"), " ")).alias("word")
    )
    
    # Filter hashtags and count them within windows
    hashtag_counts = words_df \
        .filter(col("word").startswith("#")) \
        .groupBy(
            window(col("event_time"), "15 minutes"),
            col("word")
        ) \
        .count() \
        .orderBy(col("count").desc())
    
    # Output hashtag counts by window
    hashtag_query = hashtag_counts \
        .writeStream \
        .outputMode("complete") \
        .format("console") \
        .option("truncate", "false") \
        .foreachBatch(process_hashtag_window_batch) \
        .trigger(processingTime='1 minute') \
        .start()
    
    logger.info("Hashtag query started")
    
    # Add this at the end of processing or periodically to track Spark memory
    try:
        # Get Spark memory metrics (this is optional and may require appropriate Spark configuration)
        spark_metrics = spark.sparkContext._jvm.org.apache.spark.SparkEnv.get().memoryManager().executionMemoryUsed() / (1024 * 1024)
        logger.info(f"Spark execution memory used: {spark_metrics:.2f} MB")
        
        # You could also save this value to your performance metrics table
        save_performance_metrics("spark_memory", 0, spark_metrics)
    except Exception as e:
        logger.error(f"Could not retrieve Spark memory metrics: {e}")
        
    # Wait for all queries to terminate
    logger.info("Waiting for queries to terminate...")
    spark.streams.awaitAnyTermination()

if __name__ == "__main__":
    try:
        # Create required tables
        if create_required_tables():
            logger.info("Required tables created successfully")
            main()
        else:
            logger.error("Failed to create required tables, aborting")
    except Exception as e:
        logger.error(f"Unhandled exception in main application: {e}")
