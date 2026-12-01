# Data Model: Projection Consumer Payload-Safe Logging

Nothing is persisted. The feature adds one in-memory value type, the spec's **consumed-record log
line**.

## `ConsumedRecordLogLine`

- **Package**: `io.payconductor.projection.domain.consumer`.
- **Kind**: a JDK-only record. It imports only `java.util.OptionalInt`.
- **What it holds**: the identity of one consumed record (its coordinates) and the size of its
  value.
- **What it never holds**: the value, the key, the headers or the timestamp. Neither `message()`
  nor the generated `toString()` can therefore print them.

| Component | Type | Filled from (adapter) | Rendered as |
|---|---|---|---|
| `topic` | `String` | `ConsumerRecord.topic()` | `topic=<topic>` |
| `partition` | `int` | `ConsumerRecord.partition()` | `partition=<decimal>` |
| `offset` | `long` | `ConsumerRecord.offset()` | `offset=<decimal>` |
| `payloadSize` | `OptionalInt` | `ConsumerRecord.serializedValueSize()`; empty when it is `ConsumerRecord.NULL_SIZE` (-1) | `payload_size=<decimal>`, or `payload_size=<null>` when empty |

### Construction

- `withValue(String topic, int partition, long offset, int payloadSizeBytes)`: a record whose value
  is present. That includes an empty value, which has size `0`.
- `withoutValue(String topic, int partition, long offset)`: a record with no value (a tombstone).
- The canonical constructor stays public, because records can't hide it. The adapter uses only the
  factories.

### Constants

- `NULL_VALUE = "<null>"` replaces the size when `payloadSize` is empty. kafka-pipeline's
  `DlqLogEvent.NULL_VALUE` uses the same marker.

### Rendering: `message()`

```text
Received payment event: topic=<topic> partition=<partition> offset=<offset> payload_size=<size|<null>>
```

- **Labels**: the prefix and the four `name=value` pairs, in that order, separated by single
  spaces.
- **Numbers**: decimal, with no grouping or locale formatting.
- **Size**: an empty value renders `payload_size=0`; a missing value renders `payload_size=<null>`.

### Invariants

The record enforces none of these, because a failing check would add a failure path (FR-007). Its
only producer, the adapter, guarantees them from Kafka's own invariants:

| Invariant | Guaranteed by |
|---|---|
| `topic` is non-null and matches `[a-zA-Z0-9._-]+` | Kafka's topic-name rules; `ConsumerRecord` rejects a null topic |
| `partition` ≥ 0, `offset` ≥ 0 | the broker's fetch response |
| a present `payloadSize` ≥ 0 | the adapter maps `NULL_SIZE` to `withoutValue`, and kafka-clients reports any other size as the fetched byte count |
| `payloadSize` is non-null | the adapter uses only the factories |

### States

| State | Factory | `payload_size` |
|---|---|---|
| Value present, non-empty | `withValue(…, n)` with n > 0 | `n` |
| Value present, empty | `withValue(…, 0)` | `0` |
| No value | `withoutValue(…)` | `<null>` |

## Relationship to Kafka (adapter only)

`PaymentEventConsumer` receives the record's
`io.smallrye.reactive.messaging.kafka.api.IncomingKafkaRecordMetadata` as an injected parameter.
Its `lineFor(metadata.getRecord())` is the only place Kafka types meet the record:
- it reads `topic()`, `partition()`, `offset()` and `serializedValueSize()`;
- it never reads `value()`, `key()`, `headers()` or `toString()`.
