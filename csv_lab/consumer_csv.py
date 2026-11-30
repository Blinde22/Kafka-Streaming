# Write your csv consumer code here

from kafka import KafkaConsumer

# Kafka config
BOOTSTRAP_SERVERS = "127.0.0.1:9092"
TOPIC = "transactions-csv"
GROUP_ID = "csv-consumer-group"


def main():
    consumer = KafkaConsumer(
        TOPIC,
        bootstrap_servers=BOOTSTRAP_SERVERS,
        group_id=GROUP_ID,
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        value_deserializer=lambda value: value.decode("utf-8")
    )

    print("Consumer started. Waiting for messages...")

    try:
        for message in consumer:
            print(
                f"Received: {message.value} | "
                f"Partition: {message.partition} | "
                f"Offset: {message.offset}"
            )

    except KeyboardInterrupt:
        print("\nConsumer stopped.")

    finally:
        consumer.close()


if __name__ == "__main__":
    main()
