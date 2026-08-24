import json
import random
import time
from datetime import datetime
from kafka import KafkaProducer

# --- Kafka Producer Setup ---
producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

# --- Entities ---
ACCOUNTS = [f"ACC_{i}" for i in range(1, 201)]
INTERMEDIARIES = [f"INT_{i}" for i in range(1, 21)]
SHELL_COMPANIES = [f"SHELL_{i}" for i in range(1, 6)]

def generate_transaction(sender, receiver, amount=None):
    """Generate a single transaction event."""
    txn = {
        "transaction_id": f"TXN_{random.randint(100000,999999)}",
        "timestamp": datetime.utcnow().isoformat(),
        "sender": sender,
        "receiver": receiver,
        "amount": amount or random.randint(100, 9900),
        "channel": random.choice(["wire", "ACH", "SWIFT"]),
        "ip_address": f"192.168.{random.randint(0,255)}.{random.randint(0,255)}"
    }
    return txn

def send_transaction(txn, label="Normal"):
    producer.send("transactions", txn)
    print(f"{label} Sent: {txn}")

# --- Fraud Patterns ---
def starburst_pattern():
    """50 accounts funneling into one shell company."""
    target_shell = random.choice(SHELL_COMPANIES)
    selected_accounts = random.sample(ACCOUNTS, 50)
    for acc in selected_accounts:
        txn = generate_transaction(sender=acc, receiver=target_shell, amount=random.randint(8900, 9900))
        send_transaction(txn, label="Starburst")
        time.sleep(0.1)

def nested_layering_pattern():
    """Account → Intermediary → Shell company chain."""
    sender = random.choice(ACCOUNTS)
    intermediary = random.choice(INTERMEDIARIES)
    shell = random.choice(SHELL_COMPANIES)

    # Step 1: Account → Intermediary
    txn1 = generate_transaction(sender=sender, receiver=intermediary, amount=random.randint(8500, 9900))
    send_transaction(txn1, label="Layering Step 1")

    # Step 2: Intermediary → Shell
    txn2 = generate_transaction(sender=intermediary, receiver=shell, amount=txn1["amount"])
    send_transaction(txn2, label="Layering Step 2")

# --- Streaming Loop with Limit ---
if __name__ == "__main__":
    # --- Send a single test transaction ---
    txn = generate_transaction("ACC_101", "ACC_202", amount=5000)
    send_transaction(txn, label="TestTxn")
    
    MAX_TRANSACTIONS = 1000   # set your limit here
    count = 0
# --- Latency Test Transaction ---
    txn = {
        "transaction_id": f"TXN_{random.randint(100000,999999)}",
        "emit_ts": datetime.utcnow().isoformat(),
        "sender": "ACC_1",
        "receiver": "ACC_2",
        "amount": 5000
    }
    send_transaction(txn, label="LatencyTest")
    try:
        while count < MAX_TRANSACTIONS:
            # Background transaction
            txn = generate_transaction(
                sender=random.choice(ACCOUNTS),
                receiver=random.choice(ACCOUNTS + SHELL_COMPANIES)
            )
            send_transaction(txn)
            count += 1

            # Occasionally trigger fraud patterns
            if random.random() < 0.05:
                print("\n--- Triggering Starburst Burst ---\n")
                starburst_pattern()
                count += 50  # approximate increment

            if random.random() < 0.05:
                print("\n--- Triggering Nested Layering ---\n")
                nested_layering_pattern()
                count += 2  # two transactions per layering

            time.sleep(random.uniform(0.5, 2.0))

    except KeyboardInterrupt:
        print("\nSimulation stopped by user.")

    finally:
        producer.close()
        print(f"\nSimulation finished after {count} transactions.")
