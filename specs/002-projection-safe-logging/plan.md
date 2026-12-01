# Implementation Plan: Projection Consumer Payload-Safe Logging

**Branch**: `002-projection-safe-logging` | **Date**: 2026-12-01 | **Spec**: [spec.md](spec.md)
**Input**: Feature specification from `/specs/002-projection-safe-logging/spec.md`
**Plan status**: complete

## Summary

`PaymentEventConsumer` logs every consumed payment event's full JSON at DEBUG, and
projection-service turns DEBUG on for `io.payconductor`. The plan has four parts.

- **Signature**: the consumer gains a second, injected parameter,
  `IncomingKafkaRecordMetadata<String, String>`. The `String` payload stays first, so SmallRye still
  treats the method as a PAYLOAD subscriber and acks each record after the method returns, as it
  does today. An explicit `@Acknowledgment(POST_PROCESSING)` pins that default.
- **The line**: for each record the consumer writes one DEBUG line, built by a new JDK-only record,
  `ConsumedRecordLogLine`, from:
  - the record's topic, partition and offset;
  - the value's size as fetched from the broker (`ConsumerRecord.serializedValueSize()`).

  The line reads `Received payment event: topic=payment.events partition=2 offset=17 payload_size=245`,
  or ends `payload_size=<null>` for a record with no value. The value, key and headers are never
  read.
- **Configuration**: `application.properties` is not touched.
- **Tests**: projection-service gets its first tests:
  - a unit test for the record;
  - one `@QuarkusTest` IT run by failsafe against Testcontainers Kafka and Postgres, with a test
    profile raising `io.payconductor` to TRACE.

A throwaway spike of this design passed before the plan was written (research.md R1).

## Technical Context

**Language/Version**: Java 21 (local JDK 21.0.11-graal)  
**Primary Dependencies**: Quarkus 3.17.5:
- `quarkus-messaging-kafka`, which is SmallRye Reactive Messaging 4.25.0's Kafka connector;
- JBoss Logging on JBoss LogManager 3.1.1;
- `quarkus-smallrye-health`;
- kafka-clients 3.8.1. The parent imports the Spring Boot BOM before quarkus-bom, so Boot's version wins wherever both manage an artifact (research.md R2).

**Storage**: N/A. No persisted state. The datasource, Flyway (whose `db/migration` location is empty) and Hibernate ORM (disabled: there are no entities) are untouched.  
**Testing**:
- JUnit 5.11.4 with quarkus-junit5 3.17.5, AssertJ 3.26.3, Awaitility 4.2.2 and RestAssured.
- Testcontainers 1.20.4: `ConfluentKafkaContainer` on `confluentinc/cp-kafka:7.7.1` and `PostgreSQLContainer` on `postgres:17-alpine`, the images in `docker-compose.yml`.
- Surefire 3.5.2 runs the unit tests; failsafe 3.5.2 runs the `*IT` classes.

**Target Platform**: Quarkus service, JVM and native image. Tests run in JVM mode only; the change adds no reflection (research.md R9).  
**Project Type**: Maven multi-module backend. This feature touches one module (`projection-service`) and one README comment.  
**Performance Goals**: No material change. With DEBUG off, the guard skips all work. With DEBUG on, each line is about 90 characters instead of the full event.  
**Constraints**:
- **FR-001**: no part of a record value in any log output. That holds at TRACE for `io.payconductor` and at the configured INFO everywhere else.
- **FR-006**: consumption unchanged. `application.properties` stays byte-identical, acks stay POST_PROCESSING, and the runtime classpath is unchanged (research.md R13).
- **FR-007**: no new failure path. The record validates nothing, and the adapter has no way to throw for a record the connector delivers.
- **Docker**: the ITs need it. It is already a README prerequisite.
- **Known residuals**, both outside this feature:
  - **CloudEvents parse failures**: the connector treats a record as a CloudEvent when it has a
    structured-mode `content-type` header or binary-mode `ce_*` headers. If its value or attributes
    then fail to parse, the channel stops inside the connector, before the consumer runs, and
    SmallRye's WARN can quote value or header text. The behaviour is pre-existing, and closing it
    needs a channel setting that FR-006 forbids. The spec carves it out of FR-001 (spec
    Clarifications; research.md R7).
  - The native image isn't built by the tests (research.md R9).

**Scale/Scope**: One consumer. One new and one edited main class, one edited pom and one README comment. One unit test class, one IT class with two test helpers, and one test resource.

## Constitution Check

*GATE: Must pass before Phase 0 research. Re-check after Phase 1 design.*

| Principle / standard | Assessment | Status |
|---|---|---|
| I. Correctness Before Performance | No trade-off. The `isDebugEnabled()` guard only skips building a string; it doesn't change consumption. | PASS |
| II. Idempotency Is Mandatory | The consumer has no side effect beyond the log line. A redelivered record logs again with the same coordinates, so duplicates become visible. Ack and commit behaviour are unchanged (FR-006). | PASS |
| III. Transactional Outbox by Default | No database write or Kafka publish is added. | PASS (N/A) |
| IV. Append-Only Ledger | No ledger involvement. | PASS (N/A) |
| V. No Sensitive Data in Logs | This feature applies the principle to the projection consumer. The line holds coordinates and a byte count only, so there is nothing to mask. Today's payloads carry no PAN or CVV; the leak is idempotency keys and processor failure text (spec Intent). | PASS |
| VI. Hexagonal Boundaries | `ConsumedRecordLogLine` lives in `io.payconductor.projection.domain.consumer` and imports only `java.util.OptionalInt`. Kafka and SmallRye types stay in `infrastructure/consumer`: `IncomingKafkaRecordMetadata`, `ConsumerRecord` and its `NULL_SIZE` sentinel. | PASS |
| VII. Production Standard | Nothing new throws, so no exception type is needed. The Javadoc states the logging rule for the next engineer, and the Phase 1/Phase 2 routing comments stay (spec Assumptions). There is no "simplified" or TODO wording. **Deviation**: the principle asks for structured logging, but the line is `name=value` text on JBoss LogManager's plain-text console, because a JSON log format is a spec Non-Goal (see Complexity Tracking). | PASS with recorded deviation |
| Stack | No new runtime dependency. Four test-scope dependencies are added: Testcontainers `kafka` and `postgresql`, AssertJ and Awaitility. The parent's BOMs manage all four versions, and kafka-pipeline already uses them. **Deviation**: `.claude/CLAUDE.md` fixes Logback with logstash-logback-encoder (structured JSON). projection-service has always logged through Quarkus's JBoss LogManager as plain text, and the spec keeps its log format out of scope (see Complexity Tracking). | PASS with recorded deviation |
| Dependency injection | No injection is added; the consumer has no collaborators. | PASS (N/A) |
| Braces | `} else {`, `} catch (…) {` and `} finally {` stay on the closing-brace line in every new file. | PASS |
| Tests | `ConsumedRecordLogLineTest`, run by surefire, is domain-only: no Quarkus and no mocks. Every test that boots Quarkus is an `*IT` run by failsafe against Testcontainers Kafka and Postgres. The tests assert behaviour: log output, committed offsets and channel liveness. Names follow `should_…_when_…`. | PASS |
| Build gate | `mvn clean install` now also runs projection-service's unit tests and IT, which adds about 30–40 s and needs Docker. Its output is shown before anything is claimed. | PASS |
| Phase scope | Phase 1. No deserialising or routing is added (spec Non-Goals). | PASS |
| Plan review | Full path: a fresh plan reviewer each round, until GO. | PASS (pending) |
| Commits | Conventional Commits with the `projection-service` scope, and no AI trailer. | PASS |

## Design Decision

**Chosen**: Pragmatic balance (C), with design B's `withValue`/`withoutValue` factories over
`OptionalInt` in place of C's "a negative size means no value" rule (Gate 2, 2026-12-01)

- **`ConsumedRecordLogLine`** (new, `domain/consumer`) is a JDK-only record.
  - Signature: `record ConsumedRecordLogLine(String topic, int partition, long offset, OptionalInt payloadSize)`.
  - `NULL_VALUE = "<null>"`, the same marker 001 uses.
  - Factories `withValue(topic, partition, offset, int payloadSizeBytes)` and
    `withoutValue(topic, partition, offset)`.
  - `message()` renders
    `Received payment event: topic=<topic> partition=<n> offset=<n> payload_size=<bytes>`. When
    `payloadSize` is empty, `<null>` replaces the size.
    - The old prefix stays, so existing searches on it still match.
  - It validates nothing, so building or rendering a line can't fail a record (FR-007). Kafka
    already guarantees the ranges.
- **`PaymentEventConsumer`** (edited):
  - **Signature**: `public void onPaymentEvent(String eventJson, IncomingKafkaRecordMetadata<String, String> metadata)`.
    - The metadata type is `io.smallrye.reactive.messaging.kafka.api.IncomingKafkaRecordMetadata`,
      the class the connector attaches to every record.
    - `@Incoming("payment-events")` and `@Blocking` stay.
  - **Acknowledgement**: `@Acknowledgment(Acknowledgment.Strategy.POST_PROCESSING)` is added. The
    method already gets that strategy by default (research.md R3), so behaviour doesn't change. The
    annotation pins it, so a later signature change can't move it silently.
  - **Body**: `if (log.isDebugEnabled()) { log.debug(lineFor(metadata.getRecord()).message()); }`.
    The Phase 1/Phase 2 comments stay.
  - **`private static ConsumedRecordLogLine lineFor(ConsumerRecord<?, ?> record)`** reads only
    `topic()`, `partition()`, `offset()` and `serializedValueSize()`. `ConsumerRecord.NULL_SIZE`
    maps to `withoutValue`, and any other size to `withValue`.
  - **The Javadoc says**:
    - the line never carries the value, key or headers (Constitution V);
    - `eventJson` must stay the first parameter, because it keeps the PAYLOAD shape and its
      post-processing ack;
    - never log `eventJson`, `metadata`, the key, the headers, or `metadata.getRecord()` (its
      `toString()` prints the value);
    - `metadata` is never null on this channel, and `PaymentEventConsumerIT` is what guards that.
- **`projection-service/pom.xml`** (edited):
  - four test-scope dependencies, with versions from the parent's BOMs;
  - a failsafe binding, whose version and executions come from the parent's pluginManagement. It
    sets:
    - `classesDirectory`: `${project.build.outputDirectory}`;
    - `systemPropertyVariables`: `java.util.logging.manager` = `org.jboss.logmanager.LogManager`
      and `maven.home` = `${maven.home}`.
- **`projection-service/src/test/resources/docker-java.properties`** (new): `api.version=1.44`,
  copied from kafka-pipeline with its comment.
- **`README.md`** (edited): the Getting Started build comment names projection-service's ITs
  alongside kafka-pipeline's as needing Docker.
- **Tests**: see the next section.

### Test design

**`ConsumedRecordLogLineTest`** (unit test, run by surefire)
- It uses only the JDK and AssertJ, and asserts literals, not constants.
- The tests:
  - `should_label_topic_partition_offset_and_size_when_record_has_a_value`: the exact line
    (FR-002, FR-005).
  - `should_log_size_zero_when_value_is_empty` (FR-004).
  - `should_log_no_value_marker_when_record_has_no_value` (FR-004).
  - `should_render_offset_and_size_exactly_when_they_are_at_their_maximum`: `Long.MAX_VALUE` and
    `Integer.MAX_VALUE` (FR-003 and large payloads). It kills a narrowing cast.

**`PaymentEventConsumerIT`** (`@QuarkusTest @TestProfile(PaymentEventConsumerIT.Profile.class)`, run
by failsafe). One boot serves all three methods.

- **`Profile`** (nested `QuarkusTestProfile`):
  - registers the test resource `KafkaPostgresTestResource`;
  - sets `quarkus.log.category."io.payconductor".level` and `.min-level` to TRACE. Min-level is a
    build-time setting, so only a profile can raise it;
  - sets `quarkus.http.test-port=0` and `quarkus.devservices.enabled=false`;
  - leaves the root logger at the service's INFO. Nothing else is overridden (research.md R8).
- **`KafkaPostgresTestResource`** starts both containers and creates `payment.events` with 3
  partitions before the app subscribes. It returns only `kafka.bootstrap.servers` and the three
  datasource settings.
- **`LogCapture`** is a `java.util.logging.Handler` at `Level.ALL`, attached to the root logger for
  the length of one test method. It keeps each record's `Level` object, not only its name.
  - It renders each record with JBoss `PatternFormatter("%s%e")`: the formatted message plus any
    stack trace.
  - It keeps the level, logger name and text of each record.
- **Producing**: a raw `KafkaProducer<String, byte[]>` sends to explicit partitions.
  - Keys are UUIDs.
  - One header, `x-payconductor-test-marker`, carries a header marker. The test sets no
    `content-type`, `ce_*`, `traceparent`, `tracestate` or `baggage` header. A CloudEvent header on
    a corpus record would stop the channel for the rest of the class.
  - Each `RecordMetadata` gives the expected partition and offset.
  - **Partitions**: every batch is sent round-robin by index (`partition = i % 3`). Each method's
    first batch therefore reaches all 3 partitions:
    - Method 1's corpus goes to:
      - partition 0: the PaymentInitiated JSON and the empty value;
      - partition 1: the 8 KiB PaymentFailed JSON and the tombstone;
      - partition 2: the non-UTF-8 value.
    - Method 2 sends 3 records to each partition.
    - Method 3's three records go to partitions 0, 1 and 2, and its positive-control record goes to
      partition 0.
  - The producer reads the bootstrap servers through `ConfigProvider`
    (`kafka.bootstrap.servers`), not through the resource's static field.
- **Commits**: Admin `listConsumerGroupOffsets("projection-service")` must equal
  `listOffsets(latest)` on all 3 partitions. The test waits up to 90 s for that.
  - A partition with no committed offset counts as 0. That matters because the throttled commit
    strategy commits only partitions that have delivered a record
    (`KafkaThrottledLatestProcessedCommit`, lines 189–203).
- **Rules every method follows**, so the methods don't depend on their order:
  - it opens its own capture before producing;
  - it returns only after commits reach the end offsets;
  - it restores any log level it changed in `finally`.
- **Method 1**, `should_log_one_payload_free_coordinates_line_per_record_when_consuming_the_corpus`
  (US1 AS1–3; FR-001 to FR-005; SC-001, SC-002).
  - **Corpus**:
    - a PaymentInitiated JSON with an idempotency-key marker;
    - an 8 KiB PaymentFailed JSON whose failure text holds a marker and multi-byte characters;
    - a non-UTF-8 value: `C3 28 FF FE 80 BF` followed by a marker;
    - an empty value;
    - a no-value record (tombstone).

    The corpus follows the false-match rules in research.md R6.
  - **Precondition**: the consumer's logger must report TRACE enabled, so the "every level" claim
    can't pass vacuously.
  - **Checks**, after commits reach the end:
    - `ForbiddenText` (ported from 001) finds none of the following anywhere in the capture:
      - the markers;
      - the keys;
      - the header marker, raw and in `Arrays.toString` form;
      - every 16-character window of each value, decoded as UTF-8 and as ISO-8859-1;
      - each value of 16 bytes or more, as hex, base64 and `Arrays.toString`.
    - Every consumer entry is at DEBUG and matches
      `^Received payment event: topic=payment\.events partition=(\d+) offset=(\d+) payload_size=(\d+|<null>)$`.
    - The (partition, offset) multiset equals the produced set.
    - Each size equals the value's byte length, or `<null>` for the tombstone.
- **Method 2**, `should_commit_every_partition_to_its_end_and_stay_live_when_consuming_edge_records`
  (US2 AS1–2; FR-006, FR-007; SC-003).
  - **Corpus**: one empty, one non-UTF-8 and one no-value record on each partition.
  - **Checks**:
    - The committed offset equals the end offset on every partition.
    - `GET /q/health/live` returns 200 with `payment-events` reported OK.
    - Method 1's line checks hold for these 9 records, so SC-002 covers all three partitions.
    - The capture holds no entry from `io.smallrye.reactive.messaging*` at WARN or above, such as
      SRMSG00200, 00201, 18203, 18228 or 18241 (FATAL). That is direct evidence for FR-007.
      - The check compares `Level.intValue() >= Level.WARNING.intValue()`, not level names.
        JBoss records are named WARN, ERROR and FATAL, while JUL records are named WARNING and
        SEVERE.
    - `ForbiddenText` finds none of these records' keys, header marker or value forms in the
      capture.
- **Method 3**, `should_write_no_consumer_line_and_still_commit_when_debug_is_off` (the "DEBUG
  off" edge case).
  - **Steps**:
    1. Set the `io.payconductor` logger to INFO at runtime, restoring its previous level in
       `finally`.
    2. Produce 3 records.
  - **Checks**:
    - Commits reach the end offsets.
    - The capture holds no consumer entry.
    - `ForbiddenText` finds none of these records' keys, header marker or value forms in the
      capture.
  - **Positive control**, after the level is restored: produce 1 record, wait for its commit, and
    expect exactly one consumer line for it. That shows the handler was attached and the level was
    restored.
    - The producer's config dump can't serve as the control: after boot, Quarkus's kafka-client
      extension raises `org.apache.kafka.clients` above INFO (research.md R1).
- **US2 AS3** has two parts, neither of them a test (quickstart.md):
  - `git diff --exit-code main -- projection-service/src/main/resources/application.properties`
    covers the topic, group, deserialisers, offset reset, commit and failure settings.
  - The ack strategy comes from the method signature, not that file. R3's analysis covers it, and
    the explicit `@Acknowledgment(POST_PROCESSING)` now pins it.

### Rejected designs

| Design | What it offered | Why rejected |
|---|---|---|
| A. Smallest change | The consumer alone, with an inline `debugf`, and one `@QuarkusTest` IT. 4 files, about 300 lines. | Nothing in it can be unit-tested. The line format and the `<null>`-versus-`0` rule would be pinned only by a Docker test that takes about a minute, and PIT could only triage the changed lines, never kill their mutants. It also departs from 001, which put the line's rules in a domain record. |
| B. Clean architecture | The same record with `OptionalInt` factories (adopted). A `@QuarkusIntegrationTest` on the packaged app that reads `target/quarkus.log`, 4 IT methods and a README note. About 10 files and 800 lines. | About twice the code for the same requirements. Its IT runs at production log levels only, because the packaged artifact's min-level is fixed at build time, so a TRACE statement in the consumer would go unseen. It relies on Quarkus launcher conventions (log-file location, port, test resources with the packaged app) not verified for 3.17.5. |
| C as proposed | `int payloadSize`, with "a negative size means no value" documented in Javadoc. | Superseded at Gate 2. The no-value state belongs in the type (`OptionalInt` behind named factories) rather than in a convention, and Kafka's `NULL_SIZE` sentinel stays in the adapter. |

## Project Structure

### Documentation (this feature)

```text
specs/002-projection-safe-logging/
├── spec.md
├── plan.md              # This file
├── research.md          # Phase 0: decisions R1–R13
├── data-model.md        # Phase 1: ConsumedRecordLogLine
├── quickstart.md        # Phase 1: build, verification and a local check
├── contracts/
│   └── consumed-record-log-line.md   # Operator-facing contract for the DEBUG line
├── checklists/
│   └── requirements.md
└── tasks.md             # Phase 2 (keel:tasks)
```

### Source Code (repository root)

```text
projection-service/
├── pom.xml                                                  # EDIT: 4 test dependencies, failsafe binding
└── src/
    ├── main/
    │   ├── java/io/payconductor/projection/
    │   │   ├── domain/consumer/
    │   │   │   └── ConsumedRecordLogLine.java               # NEW: JDK-only record; factories, message()
    │   │   └── infrastructure/consumer/
    │   │       └── PaymentEventConsumer.java                # EDIT: injected metadata, guarded line, Javadoc
    │   └── resources/application.properties                 # UNCHANGED (US2 AS3)
    └── test/
        ├── java/io/payconductor/projection/
        │   ├── domain/consumer/
        │   │   └── ConsumedRecordLogLineTest.java           # unit (surefire)
        │   └── infrastructure/consumer/
        │       ├── PaymentEventConsumerIT.java              # @QuarkusTest; nested Profile and ForbiddenText (failsafe)
        │       ├── KafkaPostgresTestResource.java           # Testcontainers Kafka and Postgres lifecycle
        │       └── LogCapture.java                          # JUL root-logger handler
        └── resources/docker-java.properties                 # NEW: api.version=1.44
README.md                                                    # EDIT: build comment names projection-service's ITs
```

**Structure Decision**: `domain/consumer` mirrors `infrastructure/consumer`, the way 001's
`domain/dlq` mirrors `infrastructure/dlq` in kafka-pipeline. The module's empty `domain/model` and
`domain/port` directories are untracked placeholders. No port is added, because the adapter is the
record's only caller.

## Complexity Tracking

| Violation | Why Needed | Simpler Alternative Rejected Because |
|-----------|------------|-------------------------------------|
| Plain-text `name=value` line on JBoss LogManager's console, instead of Logback with logstash-logback-encoder structured JSON (Engineering Standards, Stack; Principle VII, structured logging) | The deviation is pre-existing: projection-service is a Quarkus module and has always logged through JBoss LogManager as plain text. The spec makes a JSON log format a Non-Goal. The cost is that the line has no separate log fields, so searches rely on the `name=value` text, which is why FR-005 labels every value. | Switching projection-service to JSON logging (`quarkus-logging-json`) changes every log line in the service and its log configuration, which the spec rules out. It needs its own decision as a follow-up. |

## Plan Review

<!-- keel: one round per fresh plan-reviewer; reviewer output verbatim, then dispositions. Skipped on the light path. -->

### Round 1 (2026-12-01)

**Verdict**: NO_GO

<details>
<summary>Reviewer output (verbatim)</summary>

## 1. Critical flaws

**C1. The plan narrows FR-001 on its own, against the approved spec** (`plan.md` Technical Context → Constraints → Known residuals; `research.md` R7).
- `spec.md` FR-001 puts "the messaging framework's output at the levels the service configures" in scope. `spec.md` Assumptions state the incoming side never logs the record value. R7 disproves that, and the plan then declares the case "outside this feature". Only the spec owner can carve it out.
- The residual is wider than "value isn't valid JSON":
  - Structured mode also fails on valid JSON with a malformed `source`, `dataschema` or `time` attribute. The `URI.create` and `DateTimeParseException` messages quote that attribute's text (`KafkaCloudEventHelper.java:95,106,116`).
  - Binary mode does the same with `ce_*` header values (`:161,174,184`). That breaks the spec's "Record key and headers: never logged" edge case.
- R7's mechanism is wrong. The parse runs in `KafkaSource`'s stream mapper (`KafkaSource.java:170-172`), and the stream failure (`:194-195`) stops the channel under any failure strategy, not because of `failure-strategy=fail`. SRMSG18228 (`KafkaLogging.java:128-130`) prints the cause.
- Close it with a recorded developer decision, one of:
  - a spec carve-out in Assumptions and FR-001 for connector CloudEvent-mode parse failures (pre-existing, with a follow-up);
  - relaxing FR-006 to allow `cloud-events=false`.

**C2. Two constitution deviations are recorded as PASS, and Complexity Tracking says "No violations"** (`plan.md` Constitution Check, Stack and VII rows; Complexity Tracking).
- `.claude/CLAUDE.md` fixes "Logback + logstash-logback-encoder (structured JSON)", and Principle VII requires structured logging. The new line is `name=value` text on JBoss LogManager's plain-text console.
- Both rows carry the justification (pre-existing in the Quarkus module; JSON format is a spec Non-Goal) but say PASS.
- `constitution.md` Governance requires recorded deviations. 001 recorded the same Stack case as "PASS with recorded deviation", with a Complexity Tracking row naming its cost (`specs/001-dlq-safe-logging/plan.md`).
- The fix is documentation only, with no design change.

## 2. Missing assumptions

- **US2 AS3 (acknowledgement)**: the ack strategy comes from the method signature this change edits, not from `application.properties`.
  - `quickstart.md` ("Verify the consumption settings are unchanged") says "an identical file means identical settings". That is false for acknowledgement.
  - The real evidence is R3, which checks out against the sources:
    - a void method whose first parameter isn't a `Message` is PAYLOAD (`MediatorConfigurationSupport.java:198-216`);
    - a PAYLOAD subscriber defaults to POST_PROCESSING (`:588-594`);
    - the record is acked after the method returns and nacked if it throws (`SubscriberMediator.java:184-202`);
    - the commit and failure handlers come from connector configuration (`KafkaSource.java:117-124`).
  - The spike's `SRMSG18214: Key deserializer omitted` (`spike2.log:166`) shows no key-deserializer default was introduced.
- **Metadata type and FR-007**:
  - The package is never named. The type must be `io.smallrye.reactive.messaging.kafka.api.IncomingKafkaRecordMetadata`, the one `IncomingKafkaRecord` attaches (`IncomingKafkaRecord.java:14,39`). The mediator resolves it with `getMetadata().get(type).orElse(null)` (`AbstractMediator.java:74-79`).
  - R3's "never null" holds only while the connector attaches that type. If an upgrade changes it, every record throws an NPE under DEBUG, which nacks it and stops the channel (fail-stop).
  - The IT in the build gate is the only guard.
- **`eventJson` delivery**: with two parameters, the payload reaches `eventJson` only if Quarkus reports `String` as the ingested type (`AbstractMediator.java:64`). Otherwise it is silently null.
  - Neither the spike nor the IT can see this, because the method never reads the parameter.
  - No FR depends on it today; Phase 1 routing will.
- **Framework output is proven on the success path only**: the corpus never triggers SRMSG00200/00201 (`ProviderLogging.java:24-30`) or SRMSG18228 (`KafkaLogging.java:128-130`). Those messages print the exception, so they stay clean only while no exception message carries record text; C1 is a known case where one does.
- **IT header key**: unspecified. It must not be any of these:
  - `content-type` (structured CloudEvent detection, `KafkaCloudEventHelper.java:441-449`);
  - a full `ce_id`/`ce_source`/`ce_type`/`ce_specversion` set (binary CloudEvent);
  - `traceparent`, `tracestate` or `baggage`.

  A structured CloudEvent header on a non-JSON value kills the channel for the rest of the class.
- **FR-003 mechanism**: R4's "size set before deserialisation" has no kafka-clients 3.8.1 citation.
  - The size is exact only if nothing in the deserializer chain advances the value buffer. `DeserializerWrapper` has no `ByteBuffer` override (`DeserializerWrapper.java:70-78`).
  - The evidence is the spike's sizes (34, 0, 6, 41). FR-006 keeps the deserializer.
- **Native**: production runs the native image (`.claude/CLAUDE.md`, Services), and R9 defers to "the next native build".
  - `application.properties:29` passes `-J-Xmx64m`, which caps the native-image builder JVM at 64 MB. That likely fails any native build today: pre-existing, not run here.
  - If so, R9 has no verification path.
- **Test/resource coupling**: the test reads `KafkaPostgresTestResource.KAFKA` statically (`SpikeIT.java:53`). That works on 3.17.5 only because the test and the resource share a classloader.
- **Method interplay**: the three methods share the topic, the group and a time-scoped capture. JUnit's method order is unspecified.
  - Method 1's multiset equality holds only if every method returns after its commits reach the end offsets.
  - Every method that changes a log level must restore it in `finally`.

## 3. Revised plan (deltas only)

1. **C1**: get the developer's decision into `spec.md`: a carve-out with a follow-up, or FR-006 relaxed for `cloud-events`. Then correct R7's scope and mechanism and the plan's Known residuals.
2. **C2**: set the Stack and VII rows to "PASS with recorded deviation" and add a Complexity Tracking row:
   - the deviation: JBoss LogManager plain text instead of Logback/logstash JSON;
   - why: pre-existing for the Quarkus module, and the format is a spec Non-Goal;
   - the cost: no separate log fields, so searches depend on the `name=value` text;
   - the follow-up: structured logging for projection-service as its own decision.
3. **US2 AS3** (`quickstart.md`, plan Test design): replace the "identical file" argument.
   - The file diff covers topic, group, deserializers, offset reset, commit and failure settings.
   - R3's signature analysis covers shape and ack.
   - Optional: put `@Acknowledgment(Acknowledgment.Strategy.POST_PROCESSING)` on the method. It is the same strategy, so behaviour doesn't change, and the ack no longer depends on the first-parameter rule.
4. **Metadata type**:
   - Name the FQCN in Design Decision, `data-model.md` and R3.
   - State in R3 and the Javadoc that the IT guards the non-null invariant.
   - Add `metadata` itself to the Javadoc's never-log list.
5. **Producing**: fix the header key (e.g. `x-payconductor-test-marker`), avoiding the names excluded in section 2.
6. **Method 3**: add a positive control so "no consumer entry" can't pass on a detached handler. Either:
   - assert the capture holds the window's non-consumer entries, such as the producer's INFO config dump; or
   - after restoring the level, produce one record and expect exactly one line.
7. **Method 2**:
   - apply Method 1's line checks to its 9 records, so SC-002 covers all three partitions;
   - assert no WARN or ERROR entry from `io.smallrye.reactive.messaging*` in its capture (no SRMSG00200, 00201, 18203 or 18228). That is direct FR-007 evidence.
8. **Test design**: state the per-method rule. Methods are order-independent, return only after commits reach the end offsets, and restore levels in `finally`.
9. **Optional**: the test reads `kafka.bootstrap.servers` through `ConfigProvider`, not the resource's static field.
10. **Optional FR-006 evidence**: diff `target/quarkus-app/lib/main` between `main` and the branch, to show the four test-scope dependencies shift no runtime version.
11. **R9**: record the `-J-Xmx64m` native-build follow-up.
12. **Wording**:
    - R3's citation for the subscriber ack default is `MediatorConfigurationSupport.java:588-594`; line 586 is the PROCESSOR branch.
    - `quickstart.md` says the IT takes "about a minute" where the plan says "about 30 s".

## 4. Verdict

NO_GO: the design holds (SmallRye 4.25.0 sources and the spike show shape, POST_PROCESSING ack, throttled commit and fail-stop handling unchanged, and the tests are non-vacuous apart from Method 3), but the plan narrows FR-001 against the approved spec (C1) and records two constitution deviations as PASS (C2); both close without a design change.

</details>

**Dispositions**:
- C1: resolved.
  - **Spec**: the carve-out is now in spec.md, in four places: FR-001, the key-and-headers edge case,
    the framework Assumption, and Clarifications (Session 2026-12-01).
  - **Basis**: Gate 2 presented the case as pre-existing, outside this spec and to be recorded as a
    follow-up, and the developer chose design C. The review's wider extent (binary-mode `ce_*`
    headers, malformed attributes) is recorded too; the mechanism and the fix are the same.
  - **Plan and research**: research.md R7 now has the corrected scope and mechanism: a failure in
    the stream mapper stops the channel under any failure strategy, and SRMSG18228 reports it. The
    plan's Known residuals match.
- C2: resolved. The Stack and VII rows now read "PASS with recorded deviation", and Complexity
  Tracking has a logging row with its cost and follow-up.
- Non-blocking deltas, all adopted:
  - **US2 AS3**: the argument is corrected in quickstart.md and the Test design. The method also
    gets an explicit `@Acknowledgment(POST_PROCESSING)`, which R1's third spike run verified.
  - **Metadata type**: the FQCN is in the Design Decision, data-model.md and R3. The Javadoc's
    never-log list now includes `metadata`, and the IT is named as the guard of its non-null
    invariant.
  - **`eventJson` delivery**: shown by R3 and R1's third run.
  - **FR-003**: R4 cites the kafka-clients 3.8.1 sources.
  - **Header key**: `x-payconductor-test-marker`, with the excluded header names listed.
  - **Bootstrap servers**: read through `ConfigProvider`.
  - **Method rules**: every method opens its own capture, returns only after commits reach the end
    offsets, and restores log levels in `finally`.
  - **Method 2**: applies Method 1's line checks to its records, and asserts no SmallRye WARN or
    ERROR.
  - **Method 3**: a positive control. The producer's config dump can't serve as one (R1).
  - **R9**: the `-J-Xmx64m` native-build follow-up.
  - **R13**: the runtime classpath is unchanged.
  - **Wording**: the R3 citation and the IT timing are fixed.

### Round 2 (2026-12-01)

**Verdict**: GO

<details>
<summary>Reviewer output (verbatim)</summary>

## 1. Critical flaws

None. Both round-1 blockers are closed, and the revision introduces no new one.

- **C1, closed.**
  - **Spec**: the carve-out is in `spec.md` in four places: FR-001; Edge Cases, "Record key and headers"; Assumptions; Clarifications, Session 2026-12-01.
  - **Plan and research**: `plan.md` (Technical Context, Known residuals) and `research.md` R7 match the spec.
  - **R7's mechanism now matches the sources**:
    - the record is built in `KafkaSource`'s stream mapper (`KafkaSource.java:170-172`);
    - the stream failure is reported at `:194-195`, whatever the failure strategy;
    - SRMSG18228 is a WARN with `@Cause` (`KafkaLogging.java:128-130`).
  - **Basis, covered case**: it is adequate for the case Gate 2 put to the developer, a structured-mode value that fails to parse.
  - **Basis, extension**: the rest is the orchestrator's same-mechanism inference, and the Clarifications "Basis" says so. It covers:
    - binary-mode `ce_*` header text, which amends the Gate-1 key-and-headers edge case;
    - malformed `source`, `dataschema` and `time` attributes.
  - **Why it doesn't block tasks**: the only fix is still `cloud-events=false`, which FR-006 forbids and Gate 2 left to a follow-up, so no task changes. It still needs the developer's explicit confirmation (section 2).
- **C2, closed.**
  - The Stack and VII rows in `plan.md` Constitution Check read "PASS with recorded deviation".
  - Complexity Tracking has a row with its cost and follow-up, as 001 did.
- **Revision checked: `@Acknowledgment(POST_PROCESSING)` changes no behaviour.**
  - For any `@Incoming` method, `processSuppliedAcknowledgement` returns the annotated strategy unchanged (`MediatorConfigurationSupport.java:83-92`).
  - The PAYLOAD-subscriber default is the same POST_PROCESSING (`:588-594`).
  - `SubscriberMediator` branches only on the configured strategy, not on where it came from (`SubscriberMediator.java:184-202`).
  - Spike3 booted, committed and reported `payment-events` live with the annotation (`spike3.log:170,201-212`).
- **Revision checked: deserialisers are unchanged.**
  - With the two-parameter signature, spike3 still logs `SRMSG18214: Key deserializer omitted` (`spike3.log:168`), so Quarkus's serde detection added no key deserializer.
  - The value deserializer is set explicitly (`application.properties:20`).
- **Revision checked: the revised IT design has already run.** The positive control, the SmallRye WARN/ERROR check and the `ConfigProvider` bootstrap are what `SpikeIT.java` ran in spike3 (`spike3.log:213-225`).

## 2. Missing assumptions

- **Developer confirmation of the extended carve-out** (`spec.md` header, Status; Clarifications, "Basis"):
  - The Status line still reads "Approved (Gate 1, 2026-11-30)", but FR-001, the key-and-headers edge case and the framework Assumption changed on 2026-12-01.
  - 001's Clarifications entry records the developer's own answer (`specs/001-dlq-safe-logging/spec.md`, Session 2026-11-27). This entry records an inference for everything beyond the structured-mode value case.
  - If the developer wants `cloud-events=false` now instead, FR-006 and US2 AS3 change, and the tasks must be regenerated.
- **The structured-mode trigger is wider than written** (`spec.md` Clarifications, "The case"; `research.md` R7, "The input"):
  - The prefix is `application/cloudevents`, not `application/cloudevents+json` (`KafkaCloudEventHelper.java:42,443`). A value such as `application/cloudevents-batch+json` is parsed as structured too.
  - The IT is unaffected, because it sets no `content-type`.
- **Null-valued CloudEvents headers** (the same follow-up):
  - `getHeader` calls `new String(header.value(), UTF_8)` (`KafkaCloudEventHelper.java:462`).
  - A null-valued `content-type` header, or a null-valued mandatory `ce_*` header that the check reaches, can therefore throw an NPE in the same stream mapper and stop the channel.
  - No record text is quoted, so FR-001 holds. It is an availability argument for the `cloud-events=false` decision.
- **The commit check fails on a partition a method leaves empty** (`plan.md` Test design, "Commits", Methods 1 and 3):
  - The throttled strategy creates a partition's offset store on its first record and commits only partitions that have one (`KafkaThrottledLatestProcessedCommit.java:189-203,223-238`).
  - A partition that has delivered nothing therefore has no committed offset, and `listConsumerGroupOffsets` omits it.
  - The spike compared that map with all three end offsets (`SpikeIT.java:79-85`). It passed only because every batch went to partition `i % 3`.
  - The plan doesn't fix the partitions for Method 1's corpus or Method 3's three records. If the method JUnit runs first sends to fewer than three partitions, the wait runs the full 90 s and fails.
- **Level names in the capture** (`plan.md` Test design, Method 2; `LogCapture`):
  - JBoss records are named `WARN`, `ERROR` and `FATAL`, and JUL records `WARNING` and `SEVERE` (`spike3.log:193,199`).
  - The spike's name filter (`SpikeIT.java:120`) misses `FATAL`, which SRMSG18241 uses (`KafkaLogging.java:187-189`).

## 3. Revised plan (deltas only)

1. **`spec.md` header**:
   - record that FR-001, the key-and-headers edge case and the framework Assumption were amended on 2026-12-01, after Gate 1;
   - put the extended carve-out to the developer as its own item at the next developer gate, before implementation.
2. **`spec.md` Clarifications and `research.md` R7**: state the structured-mode trigger as a `content-type` that starts with `application/cloudevents`.
3. **`research.md` R7, Follow-up**: add the null-valued-header NPE as an availability reason for `cloud-events=false`.
4. **`plan.md` Test design, partitions**: every method sends at least one record to each of the 3 partitions, as the spike's `i % 3` did. Alternatively, the commit check treats a partition with no committed offset as 0 when its end offset is 0. Either way, name the partitions for Method 1's corpus and Method 3's records.
5. **`plan.md` Test design, Method 2**: detect WARN or worse with `Level.intValue() >= Level.WARNING.intValue()`, not by level name.
6. **Optional**: also run `ForbiddenText` over Method 2's and Method 3's captures (the keys, the header marker and the value forms). That extends the leak check to the edge records on every partition at no extra cost.

## 4. Verdict

GO: C1 and C2 are closed, and SmallRye 4.25.0 sources and spike3 agree that the explicit POST_PROCESSING annotation changes no behaviour; what remains is a developer confirmation before implementation and test-precision deltas the tasks step can absorb.

</details>

**Dispositions**:
- none: round 2 raised no blockers.
- Non-blocking deltas:
  - **Delta 1** (spec amendment, developer confirmation): adopted, and deferred to the end of the
    run.
    - The spec header now has an **Amended** line, and Clarifications records the pending
      confirmation.
    - keel allows no developer contact outside the gates, so the extended carve-out is reported for
      confirmation in the final report.
    - It changes no task, because its only fix, `cloud-events=false`, stays out of scope.
  - **Delta 2** (structured-mode prefix): adopted. `application/cloudevents`, in the spec's
    Clarifications and R7.
  - **Delta 3** (null-valued CloudEvents header): adopted. It is in R7's follow-up as an
    availability reason.
  - **Delta 4** (partitions): adopted.
    - Batches are sent round-robin by index, and the plan names the partitions for each method's
      records.
    - A missing committed offset counts as 0.
  - **Delta 5** (level check): adopted. The check compares `Level.intValue()` at WARNING and
    above, so it also covers FATAL.
  - **Delta 6** (optional leak check): adopted. `ForbiddenText` also runs over Method 2's and
    Method 3's captures.
