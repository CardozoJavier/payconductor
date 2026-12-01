# Contract: consumed-record log line

The DEBUG line projection-service writes for each payment event it consumes. Operators and
engineers use it to trace consumption. It is not an external contract in the spec's Change
Classification sense: it is log text, not an API, schema or message format. Its field names and
order are pinned by `ConsumedRecordLogLineTest`.

## When it is written

- **Producer**: `io.payconductor.projection.infrastructure.consumer.PaymentEventConsumer`, for
  channel `payment-events` (topic `payment.events`, group `projection-service`).
- **Logger**: `io.payconductor.projection.infrastructure.consumer.PaymentEventConsumer`. Quarkus's
  default console pattern abbreviates it to `[io.pay.pro.inf.con.PaymentEventConsumer]`.
- **Level**: DEBUG. The line is written only when DEBUG is enabled for that logger.
  `application.properties` enables it through `quarkus.log.category."io.payconductor".level=DEBUG`.
- **Frequency**: once per record the consumer processes, before the record is acknowledged. A
  redelivered record writes the line again with the same coordinates.

## Format

```text
Received payment event: topic=<topic> partition=<partition> offset=<offset> payload_size=<size>
```

| Field | Meaning | Values |
|---|---|---|
| `topic` | Topic the record was read from | `payment.events` |
| `partition` | Partition of the record | decimal, ≥ 0 |
| `offset` | Offset of the record in its partition | decimal, ≥ 0 |
| `payload_size` | Byte length of the record value as received from the broker | decimal, ≥ 0; `0` for an empty value; `<null>` for a record with no value (tombstone) |

## Examples

```text
Received payment event: topic=payment.events partition=0 offset=0 payload_size=34
Received payment event: topic=payment.events partition=1 offset=0 payload_size=0
Received payment event: topic=payment.events partition=0 offset=1 payload_size=<null>
```

## Never in the line

- The record value, or any part of it. That covers idempotency keys, amounts, merchant IDs and
  failure text.
- The record key, the headers and the timestamp.

## Finding a record

Search for the coordinates, with a trailing space after the offset so that `offset=17` doesn't
also match `offset=170`:

```bash
grep 'topic=payment.events partition=2 offset=17 ' projection-service.log
```

To read the record's content, fetch it from the topic (README, "Verifying a DLQ digest",
shows the `kcat` invocation), not from the logs.

## Compatibility

- The prefix `Received payment event:` is unchanged.
- Before this feature, the rest of the line was the raw event JSON. Searches on payload content
  stop matching, which is intended.
- `<null>` is the marker kafka-pipeline's DLQ alert line uses for a missing value.
