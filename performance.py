import mysql.connector
import pandas as pd
import matplotlib.pyplot as plt
import seaborn as sns
from datetime import datetime, timedelta
import os

def compare_performance():
    # Connect to MySQL
    conn = mysql.connector.connect(
        host="localhost",
        user="user",
        password="password",
        database="twitter_data"
    )
    
    # Get performance metrics for both modes
    query = """
        SELECT mode, 
               AVG(execution_time) as avg_time, 
               MAX(execution_time) as max_time,
               MIN(execution_time) as min_time,
               AVG(memory_usage) as avg_memory,
               COUNT(*) as num_runs
        FROM performance_metrics
        WHERE timestamp >= NOW() - INTERVAL 1 DAY
        GROUP BY mode
    """
    metrics = pd.read_sql(query, conn)
    
    # Get detailed metrics for trend analysis
    detailed_query = """
        SELECT mode, execution_time, memory_usage, timestamp
        FROM performance_metrics
        WHERE timestamp >= NOW() - INTERVAL 1 DAY
        ORDER BY timestamp
    """
    detailed_metrics = pd.read_sql(detailed_query, conn)
    
    # Display summary results
    print("Performance Comparison Summary:")
    print(metrics)
    
    # Create output directory for charts
    os.makedirs("performance_charts", exist_ok=True)
    
    # Create visualizations for comparison
    plt.figure(figsize=(12, 10))
    
    # Plot 1: Execution Time Comparison
    plt.subplot(2, 2, 1)
    sns.barplot(x='mode', y='avg_time', data=metrics)
    plt.title('Average Execution Time by Processing Mode')
    plt.ylabel('Time (seconds)')
    
    # Plot 2: Memory Usage Comparison
    plt.subplot(2, 2, 2)
    sns.barplot(x='mode', y='avg_memory', data=metrics)
    plt.title('Average Memory Usage by Processing Mode')
    plt.ylabel('Memory (MB)')
    
    # Plot 3: Execution Time Trend
    plt.subplot(2, 2, 3)
    sns.lineplot(x='timestamp', y='execution_time', hue='mode', data=detailed_metrics)
    plt.title('Execution Time Trend')
    plt.ylabel('Time (seconds)')
    plt.xticks(rotation=45)
    
    # Plot 4: Memory Usage Trend
    plt.subplot(2, 2, 4)
    sns.lineplot(x='timestamp', y='memory_usage', hue='mode', data=detailed_metrics)
    plt.title('Memory Usage Trend')
    plt.ylabel('Memory (MB)')
    plt.xticks(rotation=45)
    
    plt.tight_layout()
    plt.savefig('performance_charts/performance_comparison.png')
    print(f"Saved performance charts to performance_charts/performance_comparison.png")
    
    # Check accuracy by comparing results
    check_results_accuracy(conn)
    
    conn.close()

def check_results_accuracy(conn):
    """Compare the results from batch and streaming processing to check for discrepancies"""
    
    # Check if comparison tables exist
    cursor = conn.cursor()
    cursor.execute("SHOW TABLES LIKE 'batch_results_hashtags'")
    if not cursor.fetchone():
        print("Batch results table not found. Run batch processing first.")
        return
    
    cursor.execute("SHOW TABLES LIKE 'stream_results_hashtags'")
    if not cursor.fetchone():
        print("Streaming results table not found. Run streaming processing first.")
        return
    
    # Compare hashtag counts
    hashtags_query = """
        SELECT 
            b.hashtag, 
            b.count as batch_count, 
            s.count as stream_count,
            ABS(b.count - s.count) as absolute_diff,
            CASE 
                WHEN b.count > 0 THEN (ABS(b.count - s.count) / b.count) * 100 
                ELSE 0 
            END as percent_diff
        FROM 
            batch_results_hashtags b
        JOIN 
            stream_results_hashtags s
        ON 
            b.hashtag = s.hashtag
        ORDER BY 
            percent_diff DESC
        LIMIT 10
    """
    
    try:
        hashtag_diff = pd.read_sql(hashtags_query, conn)
        print("\nAccuracy Comparison (Top Hashtags):")
        print(hashtag_diff)
        
        # Calculate overall accuracy
        if not hashtag_diff.empty:
            avg_diff = hashtag_diff['percent_diff'].mean()
            print(f"\nAverage difference: {avg_diff:.2f}%")
            
            if avg_diff < 1.0:
                print("The hashtag results are highly consistent between batch and streaming processing.")
            elif avg_diff < 5.0:
                print("The hashtag results show minor discrepancies between batch and streaming processing.")
            else:
                print("There are significant differences between batch and streaming hashtag results.")
        else:
            print("No matching hashtags found to compare.")
        
        # Create visualization for accuracy comparison
        plt.figure(figsize=(10, 6))
        if not hashtag_diff.empty:
            # Select top 5 hashtags with differences
            top_diff = hashtag_diff.head(5)
            
            # Create a bar chart
            x = range(len(top_diff))
            width = 0.35
            
            fig, ax = plt.subplots(figsize=(12, 6))
            batch_bars = ax.bar([i - width/2 for i in x], top_diff['batch_count'], width, label='Batch')
            stream_bars = ax.bar([i + width/2 for i in x], top_diff['stream_count'], width, label='Streaming')
            
            ax.set_xlabel('Hashtags')
            ax.set_ylabel('Count')
            ax.set_title('Batch vs Streaming Processing: Top Hashtags Comparison')
            ax.set_xticks(x)
            ax.set_xticklabels(top_diff['hashtag'], rotation=45, ha='right')
            ax.legend()
            
            plt.tight_layout()
            plt.savefig('performance_charts/accuracy_comparison.png')
            print(f"Saved accuracy comparison chart to performance_charts/accuracy_comparison.png")
    
    except Exception as e:
        print(f"Error comparing results: {e}")

if __name__ == "__main__":
    print("Starting performance comparison analysis...")
    compare_performance()
    print("Analysis completed!")
