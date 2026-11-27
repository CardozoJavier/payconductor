# Feature Specification: DLQ Payload-Safe Logging

**Feature Branch**: `001-dlq-safe-logging`  
**Created**: 2026-11-27  
**Status**: Approved (Gate 1, 2026-11-27)  
**Path**: full  
**Base**: a0babeeede0cc0ae13b844d3cec0fc9ff87f3f7b (main)  
**Input**: User description: "The DLQ consumer must never log raw payloads: log topic, partition, offset, key, payload size and a SHA-256 digest instead"

**Intent**: The `kafka-pipeline` dead-letter consumer currently writes every dead-lettered record's
full payload to the ERROR log. Any event that lands in the DLQ — including future events that may
carry cardholder or merchant-sensitive data — ends up in log storage, which is retained, replicated
and far more widely readable than the topics themselves. The consumer must keep enough to locate
and identify the exact record (coordinates, size, a keyed digest) while never emitting payload
content.

## Clarifications

### Session 2026-11-27

- Q: How is the HMAC digest key encoded in configuration? → A: Base64 of raw key bytes. The
  decoded bytes are the key and must be at least 32; the fingerprint hashes the decoded bytes; a
  value that isn't valid base64 fails startup.

## User Scenarios & Testing *(mandatory)*

### User Story 1 - DLQ alert line carries identity, not content (Priority: P1)

An on-call engineer sees an ERROR line for a dead-lettered record. The line tells them where the
record is (topic, partition, offset), which aggregate it belongs to (key), how large it is, and a
digest that identifies its exact content — and contains no part of the payload.

**Why this priority**: This is the compliance fix. Until it ships, every DLQ record leaks its
payload into log storage.

**Independent Test**: Consume DLQ records whose payloads contain a unique marker string; capture
all log output produced while consuming them; assert the marker never appears and each record
produced one ERROR event with all required fields.

**Acceptance Scenarios**:

1. **Given** a DLQ record with key `K`, a JSON payload containing marker `M`, at partition `P` and
   offset `O`, **When** the consumer processes it, **Then** exactly one ERROR log event is emitted
   with topic, `P`, `O`, `K`, the payload's byte length, its digest and the digest key fingerprint,
   and no log event at any level contains `M`.
2. **Given** a DLQ record whose payload is several kilobytes, **When** it is processed, **Then** no
   log event contains any 16-character substring of the payload.
3. **Given** two DLQ records with byte-identical payloads, **When** both are processed, **Then**
   both log events carry the same digest.

---

### User Story 2 - Verify a record against its log line (Priority: P2)

An engineer investigating an incident fetches the record at the logged coordinates and confirms it
is the record the log line describes, using the digest key held in the secret store and the key
fingerprint to pick the right key version.

**Why this priority**: A digest that can't be recomputed is noise. Verification is what makes the
digest worth logging, but the P1 fix delivers value without it.

**Independent Test**: For a consumed record, compute HMAC-SHA-256 over the record's raw value bytes
with the configured key, outside the service, and compare it to the logged digest; compute the
fingerprint of the same key and compare it to the logged fingerprint.

**Acceptance Scenarios**:

1. **Given** a logged DLQ event and the raw bytes of the record at its coordinates, **When** an
   engineer computes HMAC-SHA-256 over those bytes with the configured key, **Then** the result
   equals the logged digest.
2. **Given** the digest key has been rotated, **When** an engineer compares a line logged before
   the rotation with one logged after, **Then** the two lines carry different key fingerprints, and
   each fingerprint matches the key that produced its digest.
3. **Given** a record whose value bytes are not valid UTF-8, **When** it is processed, **Then** the
   logged size and digest match the exact bytes stored in the topic, not a re-encoded form.

---

### User Story 3 - The service refuses to run without a valid digest key (Priority: P3)

An engineer deploying `kafka-pipeline` without the digest key, or with a weak one, gets an immediate
startup failure that names the missing setting — never a running consumer that logs without
digests or with a guessable key.

**Why this priority**: Protects the guarantee from configuration mistakes; it only matters once the
digest exists.

**Independent Test**: Start the service with the key absent, blank, not valid base64, and decoding
to fewer than 32 bytes; assert each start fails before any record is consumed, the error names the setting, and no output
contains the supplied value.

**Acceptance Scenarios**:

1. **Given** no digest key is configured, **When** the service starts, **Then** startup fails with
   an error naming the required setting.
2. **Given** a digest key that decodes to fewer than 32 bytes, **When** the service starts, **Then**
   startup fails with an error naming the setting and the minimum length, and the supplied value
   does not appear in any output.
3. **Given** a digest key that isn't valid base64, **When** the service starts, **Then** startup
   fails with an error naming the setting and the expected encoding, and the supplied value does
   not appear in any output.
4. **Given** a valid digest key, **When** the service starts, **Then** it consumes DLQ records
   normally and logs no part of the key.

---

### Edge Cases

- **Null value (tombstone)**: size and digest are logged as an explicit null marker, distinct from
  an empty value. An empty value is logged as size `0` with the HMAC of zero bytes.
- **Null key**: logged as an explicit absent marker, not an empty string.
- **Key with control characters** (CR, LF, tabs, other non-printables): logged so it cannot break a
  log line or forge a new one.
- **Non-UTF-8 payload bytes**: size and digest are computed over the bytes exactly as received.
- **Large payload** (up to the broker's maximum message size): size is exact; the digest covers the
  whole payload with no truncation.
- **Processing failure**: if handling a DLQ record throws, no log output produced for that failure —
  by the consumer or by the messaging framework's error handling for this listener — contains the
  payload.
- **Dead-letter headers**: headers added by the dead-letter publisher (exception message,
  stack trace, original topic) may contain payload fragments; they are not logged.
- **Key rotation**: lines logged with different keys are distinguishable by their fingerprints;
  records already logged are not re-logged.

## Requirements *(mandatory)*

### Functional Requirements

- **FR-001**: The DLQ consumer MUST NOT write a record's value, or any part of it, to log output at
  any level.
- **FR-002**: For each DLQ record consumed, the consumer MUST emit exactly one ERROR log event
  containing: topic, partition, offset, key, payload size, payload digest and digest key
  fingerprint.
- **FR-003**: Payload size MUST be the byte length of the record value exactly as received from the
  broker.
- **FR-004**: The payload digest MUST be HMAC-SHA-256 over the exact record value bytes as received
  from the broker, keyed with the configured digest key, rendered as 64 lowercase hexadecimal
  characters.
- **FR-005**: The key fingerprint MUST be the first 8 lowercase hexadecimal characters of the
  SHA-256 of the decoded digest key bytes. It MUST be the same for the same key on every instance and
  restart.
- **FR-006**: The digest key MUST be supplied through external configuration (environment or secret
  store). No committed configuration file or code may contain a default or example key value.
- **FR-007**: The digest key MUST be configured as base64-encoded raw bytes; the decoded bytes are
  the HMAC key. Leading and trailing whitespace around the value MUST be ignored.
- **FR-008**: The service MUST fail to start when the digest key is missing, blank, not valid
  base64, or decodes to fewer than 32 bytes. The error MUST name the setting (plus the expected
  encoding or the minimum length, as applicable) and MUST NOT contain the supplied value.
- **FR-009**: The digest key MUST NOT appear in log output, startup output or error messages.
- **FR-010**: A null record value MUST be logged with an explicit null marker for size and digest; an
  empty value MUST be logged as size `0` with the HMAC-SHA-256 of zero bytes.
- **FR-011**: A null record key MUST be logged with an explicit absent marker.
- **FR-012**: The logged key MUST have control characters neutralised so that it cannot split or
  forge log lines.
- **FR-013**: Each field of the DLQ log event MUST be individually addressable by name, so logs can be
  filtered by topic, partition, offset, key or digest.
- **FR-014**: When handling a DLQ record fails, no log output for that failure — from the consumer or
  from the messaging framework's error handling for this listener — may contain the record's value.
- **FR-015**: The consumer's processing semantics MUST be unchanged: same topic, same consumer group,
  same offset-commit behaviour.
- **FR-016**: The service's run instructions MUST state that the digest key is required and how to
  supply it for local runs.

### Key Entities

- **DLQ Log Event**: one per consumed DLQ record. Fields: topic, partition, offset, key (or absent
  marker), payload size in bytes (or null marker), payload digest (or null marker), key fingerprint.
  Contains no payload content.
- **Digest Key**: a secret of at least 32 raw bytes, configured base64-encoded at deploy time,
  never logged. Identified in
  logs only by its fingerprint. Rotated by replacing the configured value.

### Non-Goals

- Logging dead-letter provenance headers (original topic, partition, offset, exception class or
  message, stack trace).
- Persisting DLQ records for review (the dead-letter message store is separate, later work).
- Retry classification or re-enqueueing from the DLQ.
- Payload-safe logging in other consumers. `projection-service`'s `PaymentEventConsumer` logs raw
  event JSON at DEBUG; that is a separate follow-up.
- A repository-wide log-masking layer.
- Verifying digests from lines logged under a key that has since been destroyed.

### Anti-Goals

The feature fails, even if it technically works, if:
- any path — success, failure, framework error handling — still emits payload content;
- the digest lets someone without the key confirm a guessed payload (the reason for a keyed hash);
- a missing or weak key degrades silently to logging without a digest, or with a default key;
- the digest key, or anything that recovers it, appears in logs;
- DLQ consumption semantics (offsets, group, delivery) change as a side effect.

## Success Criteria *(mandatory)*

### Measurable Outcomes

- **SC-001**: Across a test corpus of DLQ records (JSON, multi-kilobyte, non-UTF-8, empty and null
  values), 0 log events emitted while consuming them contain the corpus marker or any 16-character
  substring of any payload.
- **SC-002**: For 100% of consumed DLQ records, the logged digest equals an independent HMAC-SHA-256
  computation over the record's raw value bytes with the same key.
- **SC-003**: 100% of DLQ log events carry all seven fields of FR-002.
- **SC-004**: 100% of startups with a missing, blank, malformed or short key fail before any record is consumed,
  and 0 of those failures output the supplied key value.
- **SC-005**: From a single DLQ log line, an engineer with access to the topic and the secret store
  can fetch the record and confirm its digest in under 5 minutes.

## Change Classification *(keel, mandatory)*

| Criterion | Answer | Reason |
|---|---|---|
| Touches an external contract (API, webhook, schema)? | yes | No API, Kafka message or schema change, but it adds a mandatory deploy-time secret: every environment that runs `kafka-pipeline` must supply the digest key or the service won't start. It also changes the DLQ log line format that operators search and alert on. |
| Changes persisted data or its structure? | no | Nothing is stored; only log output and startup configuration change. |
| Easy to reverse? | yes | Reverting the change restores the previous behaviour; the new setting can then be dropped from environments. |

**Qualifies as small**: no: adds a mandatory deployment secret with fail-fast startup and changes the operator-facing DLQ log format.

## Assumptions

- **Decisions from clarification** (2026-11-27):
  - The digest is keyed HMAC-SHA-256, not plain SHA-256: a plain hash lets anyone confirm a guessed
    low-entropy payload. This refines the description's "SHA-256 digest". PCI DSS v4.0 requirement
    3.5.1.1 (keyed hashes where a hash renders PAN unreadable) informed the choice and should be
    checked against the current spec text.
  - The key is identified in logs by a fingerprint derived from the key, not by a separately
    configured key ID, so a single setting is rotated.
- **Recalled decisions**: no prior decisions about DLQ handling or log masking were found in memory.
- Constitution Principle V (No Sensitive Data in Logs) and Principle VII (Production Standard)
  apply; this feature brings the DLQ consumer into line with Principle V.
- Record keys on `payment.events` and its DLQ are aggregate IDs (payment UUIDs), as published by
  `payment-service`; they are not sensitive and are logged as-is apart from control-character
  neutralisation.
- Today's `payment.events` payloads carry IDs, merchant ID, amount and idempotency key, no card data.
  The guarantee is written for any payload, because the DLQ receives whatever its upstream topics
  carry.
- The ERROR level for a DLQ arrival is kept: a dead-lettered record is an operational alert.
- Minimum key length is 32 decoded bytes (256 bits), following RFC 2104's guidance that an HMAC key
  be at least as long as the hash output (32 bytes for SHA-256). Keys are generated as random bytes
  (e.g. `openssl rand -base64 32`); the length check can't measure entropy, so generation is an
  operational responsibility.
- Leading and trailing whitespace is ignored because secret mounts commonly append a newline;
  whitespace inside the value makes it invalid.
- Fingerprints are 8 hex characters (32 bits). That is enough to tell a handful of key versions
  apart and reveals nothing usable about a 256-bit key.
- Tests supply their own key; no shared test key is committed to production configuration.
- Phase scope: Phase 1. The dead-letter message store and retry classification mentioned in the
  consumer's current documentation stay out of scope.
