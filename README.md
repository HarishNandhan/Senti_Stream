# Sentistream - Real time sentiment Analyzer

## Sentiment Analysis with Kafka + Elasticsearch

This repository contains a small demo pipeline that ingests text messages, performs sentiment analysis, and stores results in Elasticsearch. The project uses Kafka for message transport, TextBlob for sentiment scoring, and Elasticsearch for indexing/searching results. It includes a simple Streamlit-based producer UI to send messages to Kafka and a worker (`sentimenttask.py`) that consumes messages, analyzes sentiment, and indexes them into Elasticsearch.

## Why this / Real-world use case

Problem: organizations need near-real-time insights about public sentiment around their brand, products, or breaking incidents across social media, customer feedback, and streaming logs.

How this project helps: this pipeline demonstrates a minimal end-to-end flow for capturing streaming text, running lightweight NLP sentiment analysis, and storing results for query and visualization.

Example real-world scenarios:
- Brand monitoring: ingest tweets or reviews and surface negative spikes so support teams can respond.
- Product feedback pipeline: collect in-app feedback and prioritize issues by negative polarity.
- Incident detection: detect sudden negative sentiment around a topic and trigger alerts.

## Architecture (high level)

- Streamlit producer (`producer.py`) — simple UI to create and publish text messages to a Kafka topic.
- Kafka — durable, distributed message bus. Topic names are configurable via environment variables.
- Consumer / analyzer (`sentimenttask.py`) — consumes messages, uses TextBlob to compute polarity/subjectivity, and stores enriched documents in Elasticsearch.
- Elasticsearch — stores and enables search/aggregation on sentiment documents.

## Workflow diagram

This repository includes a visual workflow diagram (`workflow-pipeline.jpg`) that shows the end-to-end data flow for the sentiment pipeline. At a glance the diagram illustrates:

- Producer (Streamlit `producer.py`) — users submit text which is published to a Kafka input topic.
- Kafka — transports and buffers messages between components (input and optional output topics).
- Consumer / Analyzer (`sentimenttask.py`) — consumes messages from the Kafka input topic, computes sentiment (polarity/subjectivity) with TextBlob, enriches the message with metadata (timestamp, score), and optionally publishes results to an output topic or directly indexes them.
- Elasticsearch — receives the enriched documents and indexes them for search, aggregation, and visualization by downstream tools or dashboards.

See the `workflow-pipeline.jpg` file in the project root for the diagram.

[![Workflow Pipeline](https://raw.githubusercontent.com/HarishNandhan/Senti_Stream/main/workflow-pipeline.jpg)](https://github.com/HarishNandhan/Senti_Stream/blob/main/workflow-pipeline.jpg)

All secrets (Kafka bootstrap servers, credentials, Elasticsearch URL and API key) are kept in a `.env` file (and `.env` is listed in `.gitignore`).

## Files of interest

- `producer.py` — Streamlit app that sends messages into Kafka (topic configurable).
- `sentimenttask.py` — consumer/worker that analyzes and indexes messages into Elasticsearch.
- `.env` — local environment file containing secrets (DO NOT COMMIT).
- `.gitignore` — ensures `.env` is not committed.
- `requirements.txt` — Python dependencies.

## Quickstart (developer instructions)

1. Clone the repo

2. Create and activate a virtual environment (PowerShell)

```powershell
python -m venv venv
.\\venv\\Scripts\\Activate.ps1
```

3. Install dependencies

```powershell
pip install -r requirements.txt
```

4. Prepare your `.env` file

Create a file named `.env` in the project root and populate it with your credentials. DO NOT commit this file. Example values (replace placeholders with real credentials):

```
# Kafka
KAFKA_BOOTSTRAP=your_kafka_bootstrap:9092
KAFKA_SECURITY_PROTOCOL=SASL_SSL
KAFKA_SASL_MECHANISMS=PLAIN
KAFKA_SASL_USERNAME=your_kafka_username
KAFKA_SASL_PASSWORD=your_kafka_password
KAFKA_GROUP_ID=sentiment_analysis_group
KAFKA_AUTO_OFFSET=earliest

# Topics
KAFKA_INPUT_TOPIC=senti_raw_msg
KAFKA_OUTPUT_TOPIC=senti_final_result

# Elasticsearch
ES_URL=https://your-elasticsearch-host:443
ES_API_KEY=your_elasticsearch_api_key
```

Notes:
- The repo already contains a `.env` placeholder file that was used to migrate secrets out of the code. Replace values with your own.
- `.env` is ignored by Git because `.gitignore` contains the entry.

5. (Optional) Download TextBlob corpora used for improved sentiment/tokenization

```powershell
python -m textblob.download_corpora
```

6. Run the Streamlit producer

```powershell
streamlit run producer.py
```

Use the simple UI to type text and send it to Kafka.

7. Run the sentiment analyzer

```powershell
python sentimenttask.py
```

This process will initialize Kafka consumer/producer clients using environment variables, consume messages from `KAFKA_INPUT_TOPIC`, analyze text with TextBlob, and index results to the configured Elasticsearch cluster.

## Environment variables (summary)

- KAFKA_BOOTSTRAP — Kafka bootstrap servers (host:port)
- KAFKA_SECURITY_PROTOCOL — security protocol, default `SASL_SSL`
- KAFKA_SASL_MECHANISMS — SASL mechanism, default `PLAIN`
- KAFKA_SASL_USERNAME — Kafka username
- KAFKA_SASL_PASSWORD — Kafka password
- KAFKA_GROUP_ID — consumer group id
- KAFKA_AUTO_OFFSET — consumer offset reset policy
- KAFKA_INPUT_TOPIC — topic name for incoming raw messages
- KAFKA_OUTPUT_TOPIC — topic name for output results
- ES_URL — Elasticsearch URL
- ES_API_KEY — Elasticsearch API key

## Security / best-practices

- Never commit `.env` or other secret-containing files to source control.
- Use a secrets manager (AWS Secrets Manager, HashiCorp Vault, Azure Key Vault) for production deployments instead of `.env`.
- For production Kafka and Elasticsearch usage, ensure TLS is enabled and access is limited by network ACLs.

## Troubleshooting

- If you see authentication errors, verify the SASL username/password and ES API key in `.env`.
- If TextBlob raises missing corpora errors, run `python -m textblob.download_corpora`.
- If Kafka connections fail, ensure your local IP / network is allowed by your Kafka provider and the bootstrap address is reachable.

## Contributing

Contributions are welcome. Please open issues for feature requests or bugs. For code changes, fork the repo and create a pull request.





