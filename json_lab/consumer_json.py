# Write your json consumer code here


import json
from kafka import KafkaConsumer, KafkaProducer

# Kafka configuration
BOOTSTRAP_SERVERS = "127.0.0.1:9092"
TOPIC = "transactions-json"
FILTERED_TOPIC = "transactions-json-filtered"
GROUP_ID = "json-filter-group"


def main():
    # Create consumer for raw JSON events
    consumer = KafkaConsumer(
        TOPIC,
        bootstrap_servers=BOOTSTRAP_SERVERS,
        group_id=GROUP_ID,
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        value_deserializer=lambda value: value.decode("utf-8")
    )

    # Create producer for filtered events
    filtered_producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        value_serializer=lambda value: json.dumps(value).encode("utf-8")
    )

    print("JSON Consumer started. Waiting for messages...")

    try:
        for message in consumer:
            try:
                # Parse JSON event
                event = json.loads(message.value)

                transaction_id = event["transaction_id"]
                user_id = event["user_id"]
                amount = float(event["amount"])

                print(
                    f"Transaction: {transaction_id} | "
                    f"User: {user_id} | "
                    f"Amount: {amount} | "
                    f"Partition: {message.partition} | "
                    f"Offset: {message.offset}"
                )

                # Filter transactions with amount > 200
                if amount > 200:
                    metadata = filtered_producer.send(
                        FILTERED_TOPIC,
                        value=event
                    ).get(timeout=10)

                    print(
                        f"Forwarded transaction {transaction_id} "
                        f"to {FILTERED_TOPIC} | "
                        f"Offset: {metadata.offset}"
                    )

            except (json.JSONDecodeError, KeyError, ValueError, TypeError) as error:
                print(
                    f"Invalid event: {message.value} | "
                    f"Error: {error}"
                )

    except KeyboardInterrupt:
        print("\nConsumer stopped.")

    finally:
        filtered_producer.flush()
        filtered_producer.close()
        consumer.close()


if __name__ == "__main__":
    main()
