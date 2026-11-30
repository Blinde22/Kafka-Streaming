**Topic Design**

I created a topic called transactions-csv with one partition to keep messages in order. Later, I increased it to two partitions.

**Producer & Consumer**

The producer sent CSV rows one by one, and the consumer received them with their partition numbers and offsets.

**Offsets & Replay**

Kafka remembers where a consumer group stopped using committed offsets. A new group can read the same messages from the beginning.

**Consumer Groups**

With one partition and two consumers, only one received messages. After adding a second partition, both consumers could receive messages.

**Ordering**

Messages stayed in order within each partition, but there was no guaranteed order between different partitions.

**Reflection Questions**

1. Why does Kafka not care about CSV structure?

Because Kafka just stores messages as bytes. It doesn't need to understand their content.

2. What problems arise from CSV in streaming systems?

Missing values, wrong formats and inconsistent data can make processing difficult.

3. Why are offsets critical?

They help consumers remember their position and allow messages to be replayed.

**Dirty CSV Data**

I tested the pipeline using CSV data with missing values, incorrect formats and duplicate transactions.

The producer sent all rows to Kafka, including incorrect ones. The consumer checked the data and printed VALID or INVALID without crashing.

I also noticed that Kafka stores messages regardless of whether their content is correct. Data validation needs to be handled by the application.