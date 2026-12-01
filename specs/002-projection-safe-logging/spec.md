# Feature Specification: Projection Consumer Payload-Safe Logging

**Feature Branch**: `002-projection-safe-logging`  
**Created**: 2026-11-30  
**Status**: Approved (Gate 1, 2026-11-30)  
**Path**: full  
**Amended**: 2026-12-01, after plan review round 1. FR-001, the key-and-headers edge case and the framework Assumption carve out CloudEvents parse failures (see Clarifications).  
**Base**: 59a7641dac0856f6af63022d4fc7dfd86bec2e88 (main)  
**Input**: User description: "projection-service: PaymentEventConsumer logs the raw payment event JSON at DEBUG (on for io.payconductor), leaking idempotency keys and processor failure text. Log only the record's topic, partition, offset and payload size, never the payload. Consumption behaviour (acks, offset commits, failure strategy) must not change. Out of scope: deserialising or routing events, JSON log format."

**Intent**: `projection-service`'s payment event consumer writes the full JSON of every event it
consumes to the log at DEBUG, and the service's configuration turns DEBUG on for
`io.payconductor`. Payment events carry merchant-supplied idempotency keys and processor failure
text, so both end up in log storage, which is kept longer and read more widely than the topic. For
each record, the consumer must log where the record is and how large it is, never what it contains,
and it must keep consuming exactly as it does today.

## Clarifications

### Session 2026-12-01

- **CloudEvents parse failures are outside FR-001** (recorded after plan review round 1).
  - **The case**: the connector treats a record as a CloudEvent in two situations:
    - in structured mode, when its `content-type` header starts with `application/cloudevents`
      (for example `application/cloudevents+json`);
    - in binary mode, when it carries the mandatory `ce_*` headers.

    If the value or a CloudEvent attribute then fails to parse (`source`, `dataschema`, `time`),
    the channel stops inside the connector, before the consumer runs. SmallRye's WARN
    `SRMSG18228` prints the parse error, which can quote value or header text.
  - **Why it is outside this feature**:
    - The behaviour is pre-existing.
    - Closing it needs `cloud-events=false` on the channel, which changes how such records are
      consumed. FR-006 and US2 AS3 rule that out.
    - payment-service sends neither kind of header.
  - **Basis**: Gate 2 (2026-12-01) presented the structured-mode case as pre-existing, outside this
    spec, and to be recorded as a follow-up, and the developer chose the design ("C with your
    additions"). The plan review later found that binary-mode headers and malformed attributes fail
    the same way, with the same fix.
  - **Follow-up**: decide `cloud-events=false` for `payment-events` together with the channel's
    failure strategy.
  - **Developer confirmation pending**: Gate 2 covered the structured-mode case of a value that
    fails to parse. The extension to binary-mode headers and malformed attributes is recorded here
    and is reported for the developer's confirmation at the end of the run. It changes no task,
    because its only fix, `cloud-events=false`, stays out of scope either way.

## User Scenarios & Testing *(mandatory)*

### User Story 1 - The per-record line carries coordinates, not content (Priority: P1)

An engineer tracing projection-service consumption sees one DEBUG line per consumed payment event.
The line gives the topic, partition, offset and payload size, and no part of the payload.

**Why this priority**: This is the fix. Until it ships, every consumed event's idempotency key and
failure text go to the logs.

**Independent Test**: Consume payment events whose payloads contain unique marker strings and
capture all log output written while consuming them. Check that no marker appears, and that each
record produced exactly one line with the four fields.

**Acceptance Scenarios**:

1. **Given** a payment event at partition `P` and offset `O` whose payload contains idempotency key
   `M`, **When** the consumer processes it, **Then** exactly one DEBUG line is written with the
   topic, `P`, `O` and the payload's byte length, each labelled with its field name, and no log
   line at any level contains `M`.
2. **Given** a payment-failed event several kilobytes long whose failure text contains marker `F`,
   **When** it is processed, **Then** no log line contains `F` or any 16-character substring of
   the payload.
3. **Given** a record with no value, **When** it is processed, **Then** its line carries an
   explicit no-value marker in place of a size.

---

### User Story 2 - Consumption is unchanged (Priority: P2)

The projection consumer keeps acknowledging each record after processing it. Its committed offsets
advance as before, and its failure handling is unchanged.

**Why this priority**: This story guards the P1 change rather than adding behaviour. A logging fix
that stops offsets from being committed, or turns the channel unhealthy, is worse than the leak.

**Independent Test**: Consume a batch of records across the topic's partitions. Check that the
consumer group's committed offsets reach the end of each partition, and that the channel's
consumption settings are the same as before.

**Acceptance Scenarios**:

1. **Given** records across the topic's partitions, **When** the consumer has processed them,
   **Then** the consumer group's committed offset on each partition equals that partition's end
   offset.
2. **Given** records with an empty value, a value that isn't valid UTF-8, and no value, **When**
   they are processed, **Then** each is acknowledged and its offset committed, and the channel
   stays healthy.
3. **Given** the channel's consumption settings before the change, **When** the change is applied,
   **Then** the topic, consumer group, value deserialisation, acknowledgement, offset-commit and
   failure-handling settings are identical.

---

### Edge Cases

- **No value (tombstone)**: logged with an explicit no-value marker, distinct from an empty value
  (size `0`). The record is processed and acknowledged as today.
- **Multi-byte or invalid UTF-8**: the size is the byte length as received from the broker, not the
  length of the decoded text.
- **Large payload** (up to the broker's maximum message size): the size is exact, and nothing of
  the payload is logged.
- **Record key and headers**: never logged, apart from the CloudEvents parse-failure report carved out
  of FR-001.
- **DEBUG off for the consumer**: no per-record line is written, and processing is unchanged.
- **Processing failure**: the consumer has no failure path of its own today, and the feature adds
  none. Existing failure handling applies unchanged.

## Requirements *(mandatory)*

### Functional Requirements

- **FR-001**: No log output written while consuming a record may contain the record's value or any
  part of it. This covers the consumer's own output at every level, and the messaging framework's
  output at the levels the service configures. It does not cover the framework's report when its
  CloudEvents support fails to parse a record: that failure handling is pre-existing, stops the
  channel before the consumer runs, and stays unchanged under FR-006 (see Clarifications).
- **FR-002**: For each consumed record, the consumer MUST write exactly one DEBUG line containing
  the record's topic, partition, offset and payload size. The line MUST NOT contain anything else
  taken from the record (no key, no headers).
- **FR-003**: Payload size MUST be the byte length of the record value exactly as received from the
  broker.
- **FR-004**: A record with no value MUST be logged with an explicit no-value marker in place of
  the size, distinct from an empty value, which is logged as size `0`.
- **FR-005**: Each value in the line MUST be labelled with its field name, so the line can be found
  by searching for a topic, partition and offset.
- **FR-006**: Consumption behaviour MUST be unchanged: the same topic, consumer group and value
  deserialisation; each record acknowledged after processing; offsets committed as before; and the
  same failure handling.
- **FR-007**: Writing the line MUST NOT add a way for processing to fail. Every record the consumer
  processes successfully today, including empty, non-UTF-8 and no-value records, MUST still be
  processed and acknowledged.

### Key Entities

- **Consumed-record log line**: one per consumed record, at DEBUG. Fields: topic, partition,
  offset, and payload size in bytes (or the no-value marker). It contains no payload content, no
  key and no headers.

### Non-Goals

- Deserialising, validating or routing events to projection handlers.
- A JSON log format for projection-service.
- Logging the record key, the headers, or a digest of the payload. 001's keyed digest isn't needed
  here: topic, partition and offset already identify the record, and there is no secret to manage.
- Changing projection-service's log levels or log configuration.
- Payload-safe logging elsewhere. `payment-service`'s `PaymentCommandHandler` logs the idempotency
  key at INFO on an idempotent hit; that is a separate follow-up.

### Anti-Goals

The feature fails, even if it technically works, if:
- any part of a payload still reaches the logs through the consumer, at any level;
- the payload is kept out of the logs by lowering a log level instead of being removed from the
  line;
- records stop being acknowledged, offsets stop advancing, records are redelivered, or the channel
  turns unhealthy as a side effect;
- a record that is processed fine today (empty, no value, non-UTF-8, large) fails after the change.

## Success Criteria *(mandatory)*

### Measurable Outcomes

- **SC-001**: Across a corpus of payment events (idempotency-key and failure-text markers,
  multi-kilobyte, multi-byte, non-UTF-8, empty and no-value records), 0 log events written while
  consuming them contain a marker or any 16-character substring of any payload.
- **SC-002**: 100% of consumed records produce exactly one per-record line, and its topic,
  partition, offset and size (or no-value marker) match the record.
- **SC-003**: After the corpus is consumed, the consumer group's committed offset on every
  partition equals that partition's end offset.

## Change Classification *(keel, mandatory)*

| Criterion | Answer | Reason |
|---|---|---|
| Touches an external contract (API, webhook, schema)? | no | Topic, consumer group, message format and APIs are unchanged, and no configuration is added. Only the text of one DEBUG line changes. |
| Changes persisted data or its structure? | no | Nothing is stored. Offsets are committed as before. |
| Easy to reverse? | yes | The change is confined to one consumer. Reverting it restores the old line, with no configuration or data to undo. |

**Qualifies as small**: yes

## Assumptions

- **Recalled decisions**:
  - `001-dlq-safe-logging` (merged 2026-11-30) set the rule for kafka-pipeline's DLQ consumer:
    never log the payload, give the size in bytes as received, and mark a no-value record
    distinctly from an empty one. This feature applies the same rule without the key and digest,
    as the description asks. 001 listed this consumer as a separate follow-up.
  - Recalled discovery (2026-11-30): on this machine's Docker Engine 29, Testcontainers 1.20.4
    needs a Docker API version pin. kafka-pipeline has one as a test resource; projection-service
    doesn't. Any test here that needs a broker depends on that.
- Constitution Principle V (No Sensitive Data in Logs) applies; this feature brings the projection
  consumer into line with it.
- The line stays at DEBUG, and `io.payconductor` stays at DEBUG in the service's configuration.
- Today's `payment.events` payloads carry the merchant ID, the amount, the idempotency key and, for
  failed payments, processor failure text. They carry no card data. The guarantee is written for
  any payload.
- Messaging-framework output is in scope at the levels the service configures (root INFO). On the
  incoming side, the framework's log messages name the channel, topic, partition, group and
  exception, never the record value (checked against the version in use). An exception's own
  message can still quote record text. The one known pre-existing case is the CloudEvents
  parse-failure report, which is carved out of FR-001 (see Clarifications).
- projection-service has no tests today; this feature adds its first.
- Phase 1 scope. The consumer's "deserialise and route" placeholder stays as it is.
