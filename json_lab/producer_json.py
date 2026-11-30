#write your json producer code here
import csv
import json
import time
from pathlib import Path
from kafka import KafkaProducer

BOOTSTRAP_SERVERS = "127.0.0.1:9092"
TOPIC = "transactions-json"

CSV_PATH = Path(__file__).parent.parent / "csv_lab" / "data" / "transactions.csv"


def main():
    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        value_serializer=lambda value: json.dumps(value).encode("utf-8")
    )

    with open(CSV_PATH, "r", encoding="utf-8", newline="") as file:
        reader = csv.DictReader(file)

        for row in reader:
            try:
                event = {
                    "transaction_id": int(row["transaction_id"]),
                    "user_id": int(row["user_id"]),
                    "amount": float(row["amount"]),
                    "timestamp": row["timestamp"]
                }

                metadata = producer.send(
                    TOPIC, value=event
                ).get(timeout=10)

                print(
                    f"Sent: {event} | "
                    f"Partition: {metadata.partition} | "
                    f"Offset: {metadata.offset}"
                )

                time.sleep(1)

            except (ValueError, KeyError, TypeError) as error:
                print(f"Skipping invalid row: {row} | Error: {error}")

    producer.flush()
    producer.close()
    print("All JSON events have been sent!")


if __name__ == "__main__":
    main()
