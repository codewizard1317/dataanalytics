from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col
from pyspark.sql.types import StructType, StringType, DoubleType
from neo4j import GraphDatabase

# Spark session
spark = SparkSession.builder \
    .appName("FraudGraphStream") \
    .getOrCreate()

# Kafka stream
df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "transactions") \
    .load()

transactions = df.selectExpr("CAST(value AS STRING)")

# Schema aligned with simulator.py
schema = StructType() \
    .add("transaction_id", StringType()) \
    .add("emit_ts", StringType()) \
    .add("timestamp", StringType()) \
    .add("sender", StringType()) \
    .add("receiver", StringType()) \
    .add("amount", DoubleType()) \
    .add("channel", StringType()) \
    .add("ip_address", StringType())

parsed = transactions.select(from_json(col("value"), schema).alias("data")).select("data.*")

# Neo4j driver
uri = "bolt://localhost:7474"
driver = GraphDatabase.driver(uri, auth=("neo4j", "password"))

def write_to_neo4j(batch_df, batch_id):
    rows = batch_df.collect()
    if not rows:
        return
    with driver.session() as session:
        for row in rows:
            if row.sender and row.receiver:
                session.execute_write(
                    lambda tx: tx.run("""
                        MERGE (s:Account {id:$src})
                        MERGE (r:Account {id:$dst})
                        MERGE (s)-[t:TRANSFERRED_TO]->(r)
                        SET t.amount = $amount,
                            t.emit_ts = coalesce($emit_ts, $timestamp),
                            t.process_ts = datetime(),
                            t.commit_ts = datetime()
                        """,
                        src=row.sender,
                        dst=row.receiver,
                        amount=row.amount,
                        emit_ts=row.emit_ts,
                        timestamp=row.timestamp
                    )
                )
        print(f"Batch {batch_id} written with {len(rows)} relationships")


