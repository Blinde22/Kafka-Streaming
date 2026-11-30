**CSV to JSON**

I converted CSV transactions into JSON, using integers for IDs, floats for amounts and strings for timestamps.

**Producer & Consumer**

The producer successfully sent JSON messages to Kafka, and the consumer read and processed them.

**Schema Evolution**

Adding a new field didn't cause problems, but removing a required field caused an error that the consumer handled.

**Topic Derivation**

I created a filtered topic containing only transactions with amounts greater than 200.

**Replay & Debugging**

Kafka stored previous messages, so I could replay them and find an incorrect transaction missing the user_id field.

**Reflection Questions**

1. Why is JSON better than CSV for streaming?

JSON has named fields and supports different data types, making it easier to work with structured data.

2. What problems does schema evolution introduce?

Changes to the structure can break consumers if they expect fields that are no longer available.

3. Why is Kafka often used as a source of truth?

Because it keeps a log of events that can be replayed and checked later, as long as they remain within the retention period.