from confluent_kafka import Consumer, Producer, KafkaError
from elasticsearch import Elasticsearch
from textblob import TextBlob
import json
import os
from datetime import datetime
import streamlit as st
from dotenv import load_dotenv

# load environment variables from .env
load_dotenv()


kafka_config = {
    'bootstrap.servers': os.getenv('KAFKA_BOOTSTRAP'),
    'security.protocol': os.getenv('KAFKA_SECURITY_PROTOCOL', 'SASL_SSL'),
    'sasl.mechanisms': os.getenv('KAFKA_SASL_MECHANISMS', 'PLAIN'),
    'sasl.username': os.getenv('KAFKA_SASL_USERNAME'),
    'sasl.password': os.getenv('KAFKA_SASL_PASSWORD'),
    'group.id': os.getenv('KAFKA_GROUP_ID', 'sentiment_analysis_group'),
    'auto.offset.reset': os.getenv('KAFKA_AUTO_OFFSET', 'earliest')
}

producer = Producer(kafka_config)
input_topics = os.getenv('KAFKA_INPUT_TOPIC', 'senti_raw_msg')


st.title("this will send data to kafka")
st.write("enter the sentiment so that we can tell you how you are feeling ")

user_input = st.text_area("enter anything that you are feeling right now")


if st.button("send this msg to kafka"):
    if user_input:
        message = {
            "text" : user_input,
            "timestmap": datetime.now().isoformat()
        }
        producer.produce(input_topics,key = "sentiment" , value = json.dumps(message))
        producer.flush()
        st.success("message sent to kafka")