---

**Analyzed**: 2026-12-01 (baseline 0 failing; build maven; tests present; setup T001)
<!-- keel:baseline
cmd: mvn verify
-->

description: "Task list for Projection Consumer Payload-Safe Logging"
---

# Tasks: Projection Consumer Payload-Safe Logging

**Input**: Design documents from `/specs/002-projection-safe-logging/`
**Prerequisites**: plan.md, spec.md, research.md, data-model.md, contracts/, quickstart.md

**Tests**: REQUIRED (keel, constitution Principle V: test-first). Each behavior task covers RED,
GREEN and refactor in one task, and names both the test path and the production path.
Non-behavior tasks (setup, config, docs) need no RED.

**Build**: Maven (`mvn verify`), JUnit 5. Unit tests (`*Test`) run under surefire. Every test that
boots Quarkus is an `*IT` and runs under failsafe, which T001 binds; those tests need Docker.
- Run projection-service's IT on its own with
  `mvn -pl projection-service verify -Dit.test=PaymentEventConsumerIT`.
- Run its unit tests with `mvn -pl projection-service test`.

**Task lines**: each task is one self-contained line. keel's brief carries only that line, the
phase, the story's acceptance scenarios and the FRs the line names. The design detail it cites is in
plan.md (Design Decision, Test design), data-model.md, research.md and contracts/, which the
implementer reads.

## Format: `[ID] [P?] [Story] Description`

- **[P]**: can run in parallel (different files, no dependencies)
- **[Story]**: the user story the task belongs to (US1, US2)

---

## Phase 1: Setup (Shared Infrastructure)

**Purpose**: give projection-service the test dependencies, the failsafe binding and the Docker API
pin that its first tests need, without changing its runtime classpath.

- [X] T001 Add projection-service's test setup per plan.md (Design Decision, `projection-service/pom.xml` and `docker-java.properties` bullets) and research R8, R10 and R13. Add the test-scope dependencies org.testcontainers:kafka, org.testcontainers:postgresql, org.assertj:assertj-core and org.awaitility:awaitility, with no version tags, because the parent's BOMs manage them. Bind maven-failsafe-plugin: its version and the integration-test and verify executions come from the parent's pluginManagement, and its configuration sets `<classesDirectory>${project.build.outputDirectory}</classesDirectory>` and the systemPropertyVariables `java.util.logging.manager` = `org.jboss.logmanager.LogManager` and `maven.home` = `${maven.home}`. Copy kafka-pipeline/src/test/resources/docker-java.properties, `api.version=1.44` with its comment, into projection-service. Run `mvn -q -pl projection-service dependency:list -DincludeScope=runtime -DoutputFile=<file outside the repository>` before editing the pom and again after. Record in the unit report that the two lists are identical (R13: the runtime classpath is unchanged), and that `mvn -pl projection-service verify` passes with no tests yet, in projection-service/pom.xml and projection-service/src/test/resources/docker-java.properties

---

## Phase 2: Foundational (Blocking Prerequisites)

None. The only shared type, `ConsumedRecordLogLine`, belongs to US1 (T002).

---

## Phase 3: User Story 1 - The per-record line carries coordinates, not content (Priority: P1) 🎯 MVP

**Goal**: each consumed payment event produces exactly one DEBUG line with its topic, partition,
offset and payload size (or `<null>`). No log output at any level contains any part of a payload.

**Independent Test**: consume a corpus whose payloads carry unique markers, capture all log output,
and assert that no marker or payload fragment appears, and that each record has exactly one line
with the four labelled fields.

- [X] T002 [US1] Add the ConsumedRecordLogLine record per data-model.md and contracts/consumed-record-log-line.md (FR-002, FR-003, FR-004, FR-005). It is JDK-only, in package io.payconductor.projection.domain.consumer, with components (String topic, int partition, long offset, OptionalInt payloadSize). It has the constant `NULL_VALUE = "<null>"` and the factories withValue(topic, partition, offset, int payloadSizeBytes) and withoutValue(topic, partition, offset). message() renders `Received payment event: topic=<topic> partition=<n> offset=<n> payload_size=<n>`, or `payload_size=<null>` when payloadSize is empty. It validates nothing (FR-007). Its Javadoc follows kafka-pipeline's DlqLogEvent: what it holds, what it never holds, and @param per component. Tests use only the JDK and AssertJ, and assert literals, not the constant: should_label_topic_partition_offset_and_size_when_record_has_a_value (the exact line); should_log_size_zero_when_value_is_empty; should_log_no_value_marker_when_record_has_no_value; should_render_offset_and_size_exactly_when_they_are_at_their_maximum (Long.MAX_VALUE offset, Integer.MAX_VALUE size) in projection-service/src/main/java/io/payconductor/projection/domain/consumer/ConsumedRecordLogLine.java (test: projection-service/src/test/java/io/payconductor/projection/domain/consumer/ConsumedRecordLogLineTest.java)
- [X] T003 [US1] Make the projection consumer log coordinates and size, never the payload, per plan.md (Design Decision; Test design: Profile, KafkaPostgresTestResource, LogCapture, Producing, Partitions, Commits, the per-method rules and Method 1), research R3 to R6, R8 and R10, and contracts/consumed-record-log-line.md (FR-001, FR-002, FR-003, FR-004, FR-005, FR-006, FR-007; SC-001, SC-002). TESTS FIRST: Method 1 must fail against the current consumer, whose DEBUG line prints the event JSON. KafkaPostgresTestResource is a QuarkusTestResourceLifecycleManager. It starts ConfluentKafkaContainer confluentinc/cp-kafka:7.7.1 and PostgreSQLContainer postgres:17-alpine, creates payment.events with 3 partitions before returning, returns only kafka.bootstrap.servers, quarkus.datasource.jdbc.url, quarkus.datasource.username and quarkus.datasource.password, and stops both containers in stop(). LogCapture is a java.util.logging.Handler at Level.ALL on the root logger for one test method. It renders each record with org.jboss.logmanager.formatters.PatternFormatter("%s%e"), keeps the record's Level object, logger name and text, and is removed by close(). PaymentEventConsumerIT is @QuarkusTest @TestProfile(PaymentEventConsumerIT.Profile.class). Its nested Profile registers the resource and overrides only quarkus.log.category."io.payconductor".level and .min-level (both TRACE), quarkus.http.test-port=0 and quarkus.devservices.enabled=false. Its nested ForbiddenText is ported from kafka-pipeline's AbstractKafkaPipelineIT per research R6, without the digest-key forms and with UTF-8-decoded 16-character windows added. It produces with a raw KafkaProducer<String, byte[]>: bootstrap servers read through ConfigProvider, UUID keys, one header x-payconductor-test-marker carrying a header marker, and partition = i % 3. Its commit wait compares Admin listConsumerGroupOffsets("projection-service") with listOffsets(latest) on all 3 partitions, counts a missing committed offset as 0, and waits up to 90 s. Method 1, should_log_one_payload_free_coordinates_line_per_record_when_consuming_the_corpus, uses the corpus and partitions in plan.md Test design. It checks, in order: the consumer's logger is TRACE-enabled; no ForbiddenText needle appears anywhere in the capture; every consumer entry is DEBUG and matches `^Received payment event: topic=payment\.events partition=(\d+) offset=(\d+) payload_size=(\d+|<null>)$`; the (partition, offset) multiset equals the produced set; and each size equals the value's byte length, or `<null>` for the tombstone. Failure messages name labels and line numbers, never matched text. THEN THE CHANGE, in PaymentEventConsumer. The signature becomes onPaymentEvent(String eventJson, io.smallrye.reactive.messaging.kafka.api.IncomingKafkaRecordMetadata<String, String> metadata). Add @Acknowledgment(Acknowledgment.Strategy.POST_PROCESSING), and keep @Incoming("payment-events"), @Blocking and the Phase 1/Phase 2 comments. The body is `if (log.isDebugEnabled()) { log.debug(lineFor(metadata.getRecord()).message()); }`. The private static lineFor(ConsumerRecord<?, ?>) reads only topic(), partition(), offset() and serializedValueSize(), and maps ConsumerRecord.NULL_SIZE to withoutValue. The class Javadoc keeps its @Blocking note and adds the logging rule per plan.md: never log eventJson, metadata, the key, the headers or metadata.getRecord(); eventJson stays first for the PAYLOAD shape and its ack; the IT guards the non-null metadata in projection-service/src/main/java/io/payconductor/projection/infrastructure/consumer/PaymentEventConsumer.java (test: projection-service/src/test/java/io/payconductor/projection/infrastructure/consumer/PaymentEventConsumerIT.java, projection-service/src/test/java/io/payconductor/projection/infrastructure/consumer/KafkaPostgresTestResource.java, projection-service/src/test/java/io/payconductor/projection/infrastructure/consumer/LogCapture.java)

**Checkpoint**: US1 is complete. Every consumed record logs one labelled coordinates line, and no
payload text reaches the logs, with `io.payconductor` at TRACE and the framework at INFO.

---

## Phase 4: User Story 2 - Consumption is unchanged (Priority: P2)

**Goal**: records are still acknowledged after processing, committed offsets reach the end of every
partition, the channel stays healthy, and the channel's settings are untouched.

**Independent Test**: consume edge-case records across all partitions, then check the committed
offsets, liveness and the absence of framework warnings. Diff `application.properties` against
`main`.

US2 adds no production code, by design (FR-006). T003 already made the one consumer change that
touches consumption: the signature that keeps the payload first, and the explicit
`@Acknowledgment` that pins its default. T004 therefore adds only the guard tests. They pass against
T003's consumer, and they would fail on a change that stopped commits, made the channel unhealthy
or wrote a line with DEBUG off.

- [X] T004 [US2] Add PaymentEventConsumerIT's consumption guards per plan.md Test design: Methods 2 and 3, and the per-method rules (FR-006, FR-007; SC-002, SC-003; US2 AS1 and AS2; the "DEBUG off" edge case). Method 2, should_commit_every_partition_to_its_end_and_stay_live_when_consuming_edge_records, sends one empty, one non-UTF-8 and one no-value record to each of the 3 partitions. It checks that: the committed offset equals the end offset on every partition; GET /q/health/live returns 200 with payment-events OK; Method 1's line checks hold for the 9 records; the capture holds no io.smallrye.reactive.messaging* entry with Level.intValue() >= Level.WARNING.intValue(); and ForbiddenText finds none of the records' keys, header marker or value forms. Method 3, should_write_no_consumer_line_and_still_commit_when_debug_is_off, sets the io.payconductor logger to INFO at runtime and restores its previous level in finally. It produces 3 records to partitions 0, 1 and 2, and checks that commits reach the end offsets, that the capture holds no consumer entry, and that ForbiddenText finds nothing. Then, as a positive control after the restore, it produces 1 record to partition 0, waits for its commit, and expects exactly one consumer line for it. Every method opens its own capture before producing, returns only after commits reach the end offsets, and restores any level it changed in finally. Also run `git diff --exit-code main -- projection-service/src/main/resources/application.properties` (US2 AS3) and record its output and exit status in the unit report in projection-service/src/test/java/io/payconductor/projection/infrastructure/consumer/PaymentEventConsumerIT.java

**Checkpoint**: US2 is complete. Acks, commits and liveness hold on every partition, including for
empty, non-UTF-8 and no-value records, and the channel's settings are unchanged.

---

## Phase 5: Polish & Cross-Cutting Concerns

- [ ] T005 Update the Getting Started build comment so that it names projection-service's integration tests alongside kafka-pipeline's as running against Testcontainers, so Docker must be running for `mvn clean install` in README.md

---

## Dependencies & Execution Order

- **T001** (setup) comes first. T002's unit test needs AssertJ, and T003 and T004 need
  Testcontainers, Awaitility, failsafe and the Docker API pin.
- **US1**: T002 → T003, because the consumer builds its line with `ConsumedRecordLogLine`.
- **US2**: T004 depends on T003. It adds methods to the same IT class and reuses its harness,
  `ForbiddenText` and line checks.
- **Polish**: T005 depends on T003, because the IT it documents must exist.
- **Order**: T001 → T002 → T003 → T004 → T005.

## Parallel Opportunities

- None worth taking. T002 to T004 form a chain through a shared type (T002) and a shared IT class
  (T003, T004). T005 only edits README.md and could run beside T004, but it is a one-line comment.

## Requirement Coverage

| Requirement | Tasks |
|---|---|
| FR-001 | T003 (Method 1 at TRACE, corpus leak check), T004 (leak check over the edge records) |
| FR-002 | T002, T003 |
| FR-003 | T002, T003 (multi-byte and non-UTF-8 sizes) |
| FR-004 | T002, T003 (empty `0` versus tombstone `<null>`) |
| FR-005 | T002, T003 (line regex) |
| FR-006 | T001 (runtime classpath unchanged), T003 (payload-first signature, explicit `@Acknowledgment`), T004 (commits, liveness, `application.properties` diff) |
| FR-007 | T002 (no validation), T003 (`lineFor` has no throwing branch), T004 (edge records committed, no SmallRye WARN or worse) |
| SC-001 | T003, T004 |
| SC-002 | T003, T004 |
| SC-003 | T003 (commit wait), T004 |
| US1 AS1 | T002, T003 |
| US1 AS2 | T003 (8 KiB failure text, 16-character windows) |
| US1 AS3 | T002, T003 |
| US2 AS1 | T004 |
| US2 AS2 | T004 |
| US2 AS3 | T004 (diff), T001 (runtime classpath) |
| Edge: tombstone versus empty | T002, T003 |
| Edge: multi-byte or invalid UTF-8 | T003 |
| Edge: large payload | T002 (maximum values), T003 (8 KiB) |
| Edge: key and headers never logged | T003 (keys and header marker as needles), T004 |
| Edge: DEBUG off | T004 (Method 3) |
| Edge: processing failure | T003 (no new failure path), T004 |
| Docs (README) | T005 |
