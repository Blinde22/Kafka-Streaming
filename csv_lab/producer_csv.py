#Write your csv producer code here


import time
from pathlib import Path
from kafka import KafkaProducer

# Kafka config
BOOTSTRAP_SERVERS = "127.0.0.1:9092"
TOPIC = "transactions-csv"

# Path to clean CSV
CSV_PATH = Path(__file__).parent / "data" / "transactions_dirty.csv"

def main():
    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        value_serializer=lambda value: value.encode("utf-8")
    )

    with open(CSV_PATH, "r", encoding="utf-8", newline="") as file:
        next(file) 

        for row in file:
            row = row.rstrip("\r\n")

            if not row:
                continue

            
            result = producer.send(TOPIC, value=row)
            metadata = result.get(timeout=10)

            print(
                f"Sent: {row} | "
                f"Partition: {metadata.partition} | "
                f"Offset: {metadata.offset}"
            )

            time.sleep(1)


    producer.flush()
    producer.close()

    print("All CSV rows have been sent!")


if __name__ == "__main__":
    main()
