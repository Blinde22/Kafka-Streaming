# Write your csv consumer code here


import csv
from io import StringIO
from datetime import datetime
from kafka import KafkaConsumer

BOOTSTRAP_SERVERS = "127.0.0.1:9092"
TOPIC = "transactions-csv"
GROUP_ID = "csv-dirty-consumer-group"

seen_ids = set()


def validate_csv(row):
    # Parse the CSV row
    fields = next(csv.reader(StringIO(row)))

    if len(fields) != 4:
        raise ValueError("Wrong number of fields")

    transaction_id, user_id, amount, timestamp = fields

    # Check required fields and data types
    transaction_id = int(transaction_id)
    user_id = int(user_id)
    amount = float(amount)
    datetime.strptime(timestamp, "%Y-%m-%d %H:%M:%S")

    # Check for duplicate transactions
    if transaction_id in seen_ids:
        raise ValueError("Duplicate transaction ID")

    seen_ids.add(transaction_id)

    return transaction_id, user_id, amount, timestamp


def main():
    consumer = KafkaConsumer(
        TOPIC,
        bootstrap_servers=BOOTSTRAP_SERVERS,
        group_id=GROUP_ID,
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        value_deserializer=lambda value: value.decode("utf-8")
    )

    print("Dirty CSV Consumer started...")

    try:
        for message in consumer:
            try:
                transaction = validate_csv(message.value)

                print(
                    f"VALID: {transaction} | "
                    f"Partition: {message.partition} | "
                    f"Offset: {message.offset}"
                )

            except (ValueError, StopIteration) as error:
                print(
                    f"INVALID: {message.value} | "
                    f"Error: {error}"
                )

    except KeyboardInterrupt:
        print("\nConsumer stopped.")

    finally:
        consumer.close()


if __name__ == "__main__":
    main()

