import random
import uuid
import json
import time
from datetime import datetime, timedelta
from kafka import KafkaProducer

# Kafka setup
producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

# Parameters
NUM_SYNDICATES = 5
SUBGROUPS_PER_SYNDICATE = 3
ENTITIES_PER_SUBGROUP = 10
TXNS_PER_ENTITY = 20
TOPIC = "syndicate-transactions"

def generate_entities():
    return [str(uuid.uuid4())[:8] for _ in range(ENTITIES_PER_SUBGROUP)]

def generate_network():
    syndicates = {}
    for s in range(NUM_SYNDICATES):
        syndicate_id = f"SYN-{s}"
        syndicates[syndicate_id] = {}
        for g in range(SUBGROUPS_PER_SYNDICATE):
            subgroup_id = f"{syndicate_id}-GRP-{g}"
            syndicates[syndicate_id][subgroup_id] = generate_entities()
    return syndicates

def generate_transaction(sender, receiver):
    return {
        "TransactionID": str(uuid.uuid4()),
        "Sender": sender,
        "Receiver": receiver,
        "Amount": round(random.uniform(100, 10000), 2),
        "Timestamp": (datetime.now() - timedelta(seconds=random.randint(0, 3600))).isoformat(),
        "Channel": random.choice(["Bank", "Crypto", "Cash", "Wire"]),
        "RiskScore": random.randint(1, 100)
    }

def stream_transactions(network):
    for syndicate, groups in network.items():
        for subgroup, entities in groups.items():
            for sender in entities:
                for _ in range(TXNS_PER_ENTITY):
                    receiver = random.choice(entities)
                    if sender != receiver:
                        txn = generate_transaction(sender, receiver)
                        txn["Syndicate"] = syndicate
                        txn["Subgroup"] = subgroup
                        producer.send(TOPIC, txn)
                        print("Sent:", txn)
                        time.sleep(0.01)  # simulate streaming pace

if __name__ == "__main__":
    network = generate_network()
    stream_transactions(network)
