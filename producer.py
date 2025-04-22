# kafka_producer.py
from kafka import KafkaProducer
import json
import time
import pandas as pd

producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda x: json.dumps(x).encode('utf-8')
)

# Load dataset
tweets_df = pd.read_csv('twitter_dataset.csv')

for _, row in tweets_df.iterrows():
    data = {
        'tweet_id': row['Tweet_ID'],
        'username': row['Username'],
        'text': row['Text'],
        'retweets': row['Retweets'],
        'likes': row['Likes'],
        'timestamp': row['Timestamp']
    }
    producer.send('tweets_topic', value=data)
    print(f"Sent: {data}")
    time.sleep(1)
