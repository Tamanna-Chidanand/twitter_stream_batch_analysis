-- Create database if not exists
CREATE DATABASE IF NOT EXISTS twitter_data;
USE twitter_data;

-- Create main tweets table if not exists (for direct DB storage)
CREATE TABLE IF NOT EXISTS tweets (
    tweet_id VARCHAR(255) PRIMARY KEY,
    username VARCHAR(100),
    text TEXT,
    retweets INT,
    likes INT,
    timestamp DATETIME
);

-- Create performance metrics table
CREATE TABLE IF NOT EXISTS performance_metrics (
    id INT AUTO_INCREMENT PRIMARY KEY,
    mode VARCHAR(20),
    execution_time FLOAT,
    memory_usage FLOAT,
    timestamp DATETIME
);

-- Create tables for analysis results
CREATE TABLE IF NOT EXISTS batch_results_hashtags (
    hashtag VARCHAR(255) PRIMARY KEY,
    count INT,
    timestamp DATETIME
);

CREATE TABLE IF NOT EXISTS stream_results_hashtags (
    hashtag VARCHAR(255) PRIMARY KEY,
    count INT,
    timestamp DATETIME
);

CREATE TABLE IF NOT EXISTS batch_results_users (
    username VARCHAR(255) PRIMARY KEY,
    tweet_count INT,
    timestamp DATETIME
);

CREATE TABLE IF NOT EXISTS stream_results_users (
    username VARCHAR(255) PRIMARY KEY,
    tweet_count INT,
    timestamp DATETIME
);
