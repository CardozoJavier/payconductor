# Data Model: DLQ Payload-Safe Logging

Nothing is persisted. These are the in-memory types and their rules. All four live in
`kafka-pipeline/src/main/java/io/payconductor/pipeline/domain/dlq/` and import only JDK types.

## PayloadDigester (final class)

Holds the HMAC key and computes payload digests and the key fingerprint.

| Member | Contract |
|---|---|
| `static PayloadDigester fromBase64Key(String settingLabel, String configured)` | Validates and builds the digester (rules below). `settingLabel` is used only to write error messages, for example `payconductor.kafka.dlq-digest-key (env PAYCONDUCTOR_DLQ_DIGEST_KEY)`. |
| `String digestHex(byte[] value)` | HMAC-SHA-256 of `value`, as 64 lowercase hex characters. `value` must be non-null; callers handle tombstones. Uses a new `Mac` per call. A `GeneralSecurityException` from `Mac.getInstance` or `Mac.init` is wrapped in `PayloadDigestException("HMAC-SHA-256 computation failed", cause)`. |
| `String keyFingerprint()` | First 8 lowercase hex characters of the SHA-256 of the decoded key bytes. Computed once, and the same on every instance and restart for the same key. |
| `String toString()` | `PayloadDigester[keyFingerprint=<fp>]`. Never includes key material. |

**Key validation** (`fromBase64Key`), in this order:

| # | Condition (after `strip()`) | Outcome |
|---|---|---|
| 1 | `configured` is null, or empty after stripping | `InvalidDigestKeyException(MISSING)`: "`<label>` is required: set it to the base64 encoding of at least 32 random bytes" |
| 2 | `Base64.getDecoder()` rejects it (bad alphabet, bad padding, inner whitespace or line break) | `InvalidDigestKeyException(NOT_BASE64)`: "`<label>` must be standard base64 (RFC 4648)". The decoder's exception is not chained. |
| 3 | Fewer than 32 decoded bytes | `InvalidDigestKeyException(TOO_SHORT)`: "`<label>` must decode to at least 32 bytes" |
| 4 | Otherwise | Builds `SecretKeySpec(decoded, "HmacSHA256")`, computes the fingerprint, checks that `Mac.getInstance("HmacSHA256")` succeeds, and zero-fills `decoded`. A `NoSuchAlgorithmException` from `MessageDigest.getInstance("SHA-256")` or `Mac.getInstance` is wrapped in `PayloadDigestException("HMAC-SHA-256 or SHA-256 unavailable in this JVM", cause)`. |

No message contains the configured value, a fragment of it, or its decoded length.

## InvalidDigestKeyException (extends RuntimeException)

| Member | Contract |
|---|---|
| `InvalidDigestKeyException(Reason reason, String message)` | The only constructor. There is no cause parameter. |
| `Reason reason()` | `MISSING`, `NOT_BASE64` or `TOO_SHORT`. |

## PayloadDigestException (extends RuntimeException)

| Member | Contract |
|---|---|
| `PayloadDigestException(String message, Throwable cause)` | The only constructor. Messages are fixed text and never include value bytes. |

## DlqLogEvent (record)

One instance per consumed DLQ record. It holds no payload bytes.

```text
record DlqLogEvent(String topic, int partition, long offset, String recordKey,
                   String payloadSize, String payloadDigest, String digestKeyFingerprint)
```

| Member | Contract |
|---|---|
| `static final String ABSENT = "<absent>"` | `recordKey` when the record key is null. |
| `static final String NULL_VALUE = "<null>"` | `payloadSize` and `payloadDigest` when the record value is null (a tombstone). |
| `static DlqLogEvent of(String topic, int partition, long offset, String key, byte[] value, PayloadDigester digester)` | `recordKey` is `ABSENT` when `key` is null, and `neutralise(key)` otherwise. When `value` is null, `payloadSize` and `payloadDigest` are both `NULL_VALUE`. Otherwise `payloadSize` is `Integer.toString(value.length)` and `payloadDigest` is `digester.digestHex(value)`. An empty array therefore gives `"0"` and the HMAC of zero bytes. `digestKeyFingerprint` is `digester.keyFingerprint()`. |
| `static String neutralise(String key)` | Escapes code point by code point (research R7). Backslash (`\`) becomes `\\`, double quote (`"`) becomes `\"`, and less-than (`<`) becomes the six characters `\u003c`. Code points of type CONTROL, FORMAT, LINE_SEPARATOR, PARAGRAPH_SEPARATOR, or lone SURROGATE become `\uXXXX`, one per UTF-16 unit. Everything else passes through unchanged. |
| `SequencedMap<String, String> fields()` | Unmodifiable, in order: `dlq_topic`, `dlq_partition`, `dlq_offset`, `dlq_record_key`, `dlq_payload_size`, `dlq_payload_digest`, `dlq_digest_key_fingerprint`. |
| `String message()` | `DLQ message received ` followed by `name=value` for each field in `fields()` order, separated by single spaces. The `dlq_record_key` value is wrapped in double quotes, with no further escaping needed because `neutralise` already turned every `"` into `\"` and every `\` into `\\`. Topic names use only Kafka-legal characters (`[a-zA-Z0-9._-]`) and need no quoting. |

**Example** (one record, structured JSON output, other members omitted):

```json
{"@timestamp":"…","level":"ERROR",
 "logger_name":"io.payconductor.pipeline.infrastructure.dlq.DeadLetterQueueConsumer",
 "message":"DLQ message received dlq_topic=payment.events.dlq dlq_partition=0 dlq_offset=42 dlq_record_key=\"6f1c2f0e-6a8e-4c43-9d55-0d6c3d1b9a21\" dlq_payload_size=512 dlq_payload_digest=9b…e1 dlq_digest_key_fingerprint=1a2b3c4d",
 "dlq_topic":"payment.events.dlq","dlq_partition":"0","dlq_offset":"42",
 "dlq_record_key":"6f1c2f0e-6a8e-4c43-9d55-0d6c3d1b9a21","dlq_payload_size":"512",
 "dlq_payload_digest":"9b…e1","dlq_digest_key_fingerprint":"1a2b3c4d"}
```

## State and lifecycle

- `PayloadDigester` is a singleton bean, created once during startup and immutable afterwards.
  Rotating the key means replacing the configured value and restarting. The fingerprint changes
  with the key.
- `DlqLogEvent` is created per record and discarded after logging.
