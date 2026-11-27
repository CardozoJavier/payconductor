# Contract: DLQ log event

**Consumers**: on-call engineers, log search and alert rules.
**Producer**: `kafka-pipeline`, logger `io.payconductor.pipeline.infrastructure.dlq.DeadLetterQueueConsumer` (unchanged name).

## Emission

- One event at level `ERROR` for each record consumed from `${payconductor.kafka.dlq-topic}`
  (default `payment.events.dlq`). A redelivered record emits again.
- Console output is logstash-format JSON, one object per line. Spring Boot's
  `logging.structured.format.console: logstash` writes the fields below as top-level members.

## Fields

All values are strings.

| Field | Value | Null handling |
|---|---|---|
| `dlq_topic` | Topic the record was read from | Never null |
| `dlq_partition` | Partition, in decimal | Never null |
| `dlq_offset` | Offset, in decimal | Never null |
| `dlq_record_key` | Record key, with control and format characters, `\`, `"` and `<` escaped (see data-model `neutralise`) | `<absent>` when the key is null |
| `dlq_payload_size` | Byte length of the record value exactly as stored | `<null>` for a tombstone. An empty value gives `0`. |
| `dlq_payload_digest` | HMAC-SHA-256 of the exact value bytes, as 64 lowercase hex characters, keyed with the configured digest key | `<null>` for a tombstone. An empty value gives the HMAC of zero bytes. |
| `dlq_digest_key_fingerprint` | First 8 lowercase hex characters of SHA-256 of the decoded digest key | Never null |

`message` is `DLQ message received` followed by the same seven `name=value` pairs, with the key in
double quotes. Plain-text log patterns still show every field this way.

## Guarantees

- The event never contains the record value, any part of it, or any record header.
- The event never contains the digest key.
- The same bytes with the same key always give the same `dlq_payload_digest`.

## Change from previous behaviour

Before this change, the line was a plain-text
`DLQ message received topic=… partition=… offset=… payload=<full payload>`. The `DLQ message received`
prefix and the logger name are kept, so existing searches on them still match. Searches on
`topic=`, `partition=` or `offset=` must move to the `dlq_*` names.
