# insert_to_mysql.py
import mysql.connector
import json
from kafka import KafkaConsumer

conn = mysql.connector.connect(
    host="localhost",
    user="user",
    password="password",
    database="twitter_data"
)

cursor = conn.cursor()

consumer = KafkaConsumer(
    'tweets_topic',
    bootstrap_servers='localhost:9092',
    value_deserializer=lambda x: json.loads(x.decode('utf-8')),
    auto_offset_reset='earliest',
    group_id='mysql_group'
)

for message in consumer:
    data = message.value
    cursor.execute("""
        INSERT INTO tweets (tweet_id, username, text, retweets, likes, timestamp)
        VALUES (%s, %s, %s, %s, %s, %s)
    """, (data['tweet_id'], data['username'], data['text'], data['retweets'], data['likes'], data['timestamp']))
    conn.commit()

