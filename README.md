# dataanalytics
 Project Name
"FinGraph": Real-Time Fraud Syndicate Analytics
<br>
Problem Statement: Standard fraud analytics rely on relational tables and isolated rules (e.g., "flag
transactions over $10,000"). They completely miss "smurfing" or complex money laundering syndicates,
where 100 seemingly unrelated accounts send $9,900 each through a maze of intermediary accounts to
evade detection.
<br>
Use Case: A risk analyst at a major bank views the FinGraph dashboard. Instead of reading a list of
suspicious transactions, they see a real-time, self-updating network graph. Streaming transaction data
flows through Kafka and is processed by Apache Flink into Neo4j. The dashboard instantly flags a
"Starburst" pattern: 50 distinct accounts, which share no common IP addresses, are all funneling microtransactions into a single offshore shell company. The analyst freezes the entire syndicate with one click.

A Python-based simulator that generates realistic, nested syndicate transaction networks and streams them into Kafka topics.

## Features
- Generates hierarchical syndicate → group → account structures
- Produces synthetic transactions with sender/receiver paths
- Streams JSON events into Kafka topics for ingestion pipelines

## Requirements
- Python 3.8+
- Kafka running locally or on a cluster

## Installation
```bash
git clone https://github.com/<your-username>/syndicate-kafka-simulator.git
cd syndicate-kafka-simulator
pip install -r requirements.txt

