from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("FraudGraphStream") \
    .getOrCreate()

df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "transactions") \
    .load()

transactions = df.selectExpr("CAST(value AS STRING)")

from pyspark.sql.functions import from_json, col
from pyspark.sql.types import StructType, StringType, DoubleType

schema = StructType() \
    .add("src_account", StringType()) \
    .add("dst_account", StringType()) \
    .add("amount", DoubleType()) \
    .add("timestamp", StringType())

parsed = transactions.select(from_json(col("value"), schema).alias("data")).select("data.*")

from neo4j import GraphDatabase

uri = "bolt://localhost:7687"
driver = GraphDatabase.driver(uri, auth=("neo4j", "password"))

def write_to_neo4j(batch_df, batch_id):
    records = batch_df.collect()
    with driver.session() as session:
        for row in records:
            session.run("""
                MERGE (src:Account {id:$src})
                MERGE (dst:Account {id:$dst})
                MERGE (src)-[:TRANSFER {amount:$amt, ts:$ts}]->(dst)
            """, src=row.src_account, dst=row.dst_account, amt=row.amount, ts=row.timestamp)

parsed.writeStream.foreachBatch(write_to_neo4j).start().awaitTermination()
