from confluent_kafka import Consumer, Producer, KafkaError
from elasticsearch import Elasticsearch
from textblob import TextBlob
import json
import os
from dotenv import load_dotenv
from datetime import datetime


# load environment variables from .env
load_dotenv()

# Kafka Configuration
kafka_config = {
    'bootstrap.servers': os.getenv('KAFKA_BOOTSTRAP'),
    'security.protocol': os.getenv('KAFKA_SECURITY_PROTOCOL', 'SASL_SSL'),
    'sasl.mechanisms': os.getenv('KAFKA_SASL_MECHANISMS', 'PLAIN'),
    'sasl.username': os.getenv('KAFKA_SASL_USERNAME'),
    'sasl.password': os.getenv('KAFKA_SASL_PASSWORD'),
    'group.id': os.getenv('KAFKA_GROUP_ID', 'sentiment_analysis_group'),
    'auto.offset.reset': os.getenv('KAFKA_AUTO_OFFSET', 'earliest')
}

es = Elasticsearch(os.getenv('ES_URL'), api_key=os.getenv('ES_API_KEY'))

consumer = Consumer(kafka_config)
input_topics = "senti_raw_msg"



def analyze_sentiment(text):
    analysis = TextBlob(text)
    return {
        "text" : text,
        "polarity": analysis.sentiment.polarity,
        "subjectivity": analysis.sentiment.subjectivity,
        "timestamp": datetime.now().isoformat()
    }
    
def store_into_elastic(sentiment_data): 
    es.index(index = "sentiment_analysis", document = sentiment_data)

consumer.subscribe([input_topics])
print("my consumer is running ....")

while True :
    msg = consumer.poll(1.0)
    if msg is None :
        continue
    if msg.error():
        print(f"the error in msg is {msg.error()}")
        continue
    
    message = json.loads(msg.value().decode('utf-8'))
    text = message.get("text","")
    
    
    sentiment_data = analyze_sentiment(text)
    
    store_into_elastic(sentiment_data)    
        
    print(f"all done till elastic {sentiment_data}")