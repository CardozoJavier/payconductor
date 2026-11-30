---

**Analyzed**: 2026-11-27 (baseline 0 failing; build maven; tests none; setup T001)
<!-- keel:baseline
cmd: mvn verify
-->

description: "Task list for DLQ Payload-Safe Logging"
---

# Tasks: DLQ Payload-Safe Logging

**Input**: Design documents from `/specs/001-dlq-safe-logging/`
**Prerequisites**: plan.md, spec.md, research.md, data-model.md, contracts/, quickstart.md

**Tests**: REQUIRED (keel, constitution Principle V: test-first). Each behavior task covers RED,
GREEN and refactor in one task, and names both the test path and the production path.
Non-behavior tasks (setup, config, docs) need no RED.

**Build**: Maven (`mvn verify`), JUnit 5 through spring-boot-starter-test. Unit tests (`*Test`) run
under surefire. Every test that starts a Spring context is an `*IT` and runs under failsafe, which
T001 binds. The Testcontainers ITs need Docker.

**Task lines**: each task is one self-contained line. keel's brief carries only that line, the
phase, the story's acceptance scenarios and the FRs the line names. The design detail it cites is in
data-model.md, research.md and contracts/, which the implementer reads.

## Format: `[ID] [P?] [Story] Description`

- **[P]**: can run in parallel (different files, no dependencies)
- **[Story]**: the user story the task belongs to (US1, US2, US3)

---

## Phase 1: Setup (Shared Infrastructure)

**Purpose**: make failsafe run the `*IT` classes against the module's compiled classes.

- [X] T001 Bind maven-failsafe-plugin in the module (version and the integration-test and verify executions come from the parent's pluginManagement) with `<configuration><classesDirectory>${project.build.outputDirectory}</classesDirectory></configuration>`, so the ITs load the compiled classes rather than the jar that spring-boot-maven-plugin repackages (research R10) in kafka-pipeline/pom.xml

---

## Phase 2: Foundational (Blocking Prerequisites)

**Purpose**: the framework-free digest core that every story uses.

- [X] T002 Add PayloadDigester per data-model.md and research R8 (FR-004, FR-005). `fromBase64Key(settingLabel, configured)` builds it from a valid base64 key of at least 32 decoded bytes. Rejection rules, strip() and messages are T006 and are out of scope here. `digestHex(byte[])` is HMAC-SHA-256 as 64 lowercase hex, with a new Mac per call; GeneralSecurityException is wrapped in PayloadDigestException("HMAC-SHA-256 computation failed", cause). Construction checks MessageDigest SHA-256 and Mac HmacSHA256 availability, wrapping NoSuchAlgorithmException in PayloadDigestException("HMAC-SHA-256 or SHA-256 unavailable in this JVM", cause), and zero-fills the decoded array after building SecretKeySpec. `keyFingerprint()` is the first 8 lowercase hex of the SHA-256 of the decoded key. `toString()` is `PayloadDigester[keyFingerprint=<fp>]` only. Also add PayloadDigestException (a (String, Throwable) constructor only). Tests: RFC 4231 test cases 6 and 7 (131-byte key) against their published outputs; the empty input, non-UTF-8 bytes C3 28 FF FE and a 1 MiB input against an independent javax.crypto.Mac; identical bytes give identical digests; the fingerprint equals an independent MessageDigest prefix, is the same for two instances of one key and differs for different keys (US2 AS2); toString contains neither the base64 key nor its hex; each test makes its own SecureRandom key in kafka-pipeline/src/main/java/io/payconductor/pipeline/domain/dlq/PayloadDigester.java and kafka-pipeline/src/main/java/io/payconductor/pipeline/domain/dlq/PayloadDigestException.java (test: kafka-pipeline/src/test/java/io/payconductor/pipeline/domain/dlq/PayloadDigesterTest.java)

**Checkpoint**: digests and fingerprints are correct and independently verified.

---

## Phase 3: User Story 1 - DLQ alert line carries identity, not content (Priority: P1) 🎯 MVP

**Goal**: every DLQ record produces one ERROR event with the seven `dlq_*` fields, and no log
output at any level contains payload content, on the success and failure paths.

**Independent Test**: consume a corpus of DLQ records carrying unique markers, capture all output,
and assert that no marker or payload fragment appears and that each record has exactly one complete
ERROR event.

- [X] T003 [US1] Add the DlqLogEvent record per data-model.md and research R6 and R7 (FR-002, FR-003, FR-010, FR-011, FR-012, FR-013). `of(topic, partition, offset, key, value, digester)`: a null key gives ABSENT `<absent>`; a null value gives NULL_VALUE `<null>` for both size and digest; an empty value gives "0" and the HMAC of zero bytes; every value is a string. `neutralise(key)` works code point by code point: `\` becomes `\\`; `"` becomes `\"`; `<` becomes the six characters `\u003c`; CONTROL, FORMAT, LINE_SEPARATOR, PARAGRAPH_SEPARATOR and lone SURROGATE code points become `\uXXXX` per UTF-16 unit; UUIDs pass unchanged. `fields()` is an unmodifiable SequencedMap in the order dlq_topic, dlq_partition, dlq_offset, dlq_record_key, dlq_payload_size, dlq_payload_digest, dlq_digest_key_fingerprint. `message()` is `DLQ message received ` followed by the seven name=value pairs, with the key in double quotes. Pinning tests: a literal `<absent>` key doesn't render as the marker; the key `x" dlq_payload_digest=00 dlq_record_key="y` leaves exactly seven parseable pairs, with the real digest intact; a key holding CR, LF, NEL U+0085, U+2028, U+2029, TAB, NUL and a bidi override produces no line break and no raw control character in kafka-pipeline/src/main/java/io/payconductor/pipeline/domain/dlq/DlqLogEvent.java (test: kafka-pipeline/src/test/java/io/payconductor/pipeline/domain/dlq/DlqLogEventTest.java)
- [X] T004 [US1] Make the DLQ consumer payload-safe end to end, per research R1 to R5, R10 and R11 and contracts/dlq-log-event.md (FR-001, FR-002, FR-003, FR-004, FR-006, FR-009, FR-013, FR-014, FR-015). TESTS FIRST: they must fail against the current consumer, which prints the payload in its own ERROR line and in spring-kafka's DEBUG Processing line. AbstractKafkaPipelineIT: singleton ConfluentKafkaContainer cp-kafka 7.7.1 and PostgreSQLContainer postgres 17-alpine, started in a static initializer, with no @Testcontainers or @Container; @SpringBootTest(classes = KafkaPipelineApplication.class); @DirtiesContext(classMode = AFTER_CLASS); OutputCaptureExtension; @DynamicPropertySource for the bootstrap servers, the datasource, a random per-run key, and a per-class payconductor.kafka.dlq-topic and payconductor.kafka.dlq-consumer-group; log levels io.payconductor and org.springframework.kafka at TRACE, org.apache.kafka at DEBUG; a raw KafkaProducer<String, byte[]> with ByteArraySerializer, never KafkaTemplate; an AdminClient wait for the committed group offset; JsonPath parsing of JSON lines; the R11 leak assertions (markers, 16-byte ISO-8859-1 windows, hex, base64 and Arrays.toString forms for payloads of 16 bytes or more, the header markers' Arrays.toString form, each raw and JSON-escaped, plus the key's base64, its 8-character windows and its hex). DeadLetterQueueConsumerIT corpus: a JSON-shaped payload with a marker, 8 KiB of alphanumerics, non-UTF-8 bytes, an empty value, a tombstone, a null key, the CR LF key `k1\r\nFORGED dlq_topic=x`, two byte-identical payloads, and kafka_dlt-exception-message and kafka_dlt-exception-stacktrace headers carrying a header marker. It asserts exactly one ERROR event per record from logger io.payconductor.pipeline.infrastructure.dlq.DeadLetterQueueConsumer, with all seven top-level dlq_* members holding the expected values and markers; each digest equals an independent HMAC over the produced bytes, and the fingerprint equals the key's SHA-256 prefix (US2 AS1, AS3); the message text carries the same pairs; no line starts with FORGED; the identical payloads share a digest; the leak assertions; the committed offset reaches the last offset + 1. DeadLetterQueueConsumerFailureIT: @MockitoBean PayloadDigester, with digestHex throwing PayloadDigestException("HMAC-SHA-256 computation failed", null) and a fixed keyFingerprint, stubbed before producing one non-null record that carries a marker and dead-letter headers; the test method waits for the line `Backoff ... exhausted for <topic>-0@<offset>` and for committed offset <offset> + 1, and runs all the leak assertions. THEN THE CHANGE: in DeadLetterQueueConsumer, add the listener `properties = ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG + "=org.apache.kafka.common.serialization.ByteArrayDeserializer"` (topic and group unchanged); change the signature to onDeadLetter(ConsumerRecord<String, byte[]> record) only, with a Javadoc note on why it has no @Payload or @Header; inject PayloadDigester through the constructor; log `log.atError().setMessage(event.message())` with one addKeyValue per field; rewrite the class Javadoc to drop the stale Phase 2 notes. Add DlqDigestConfig (@Configuration): its bean reads environment.getProperty("payconductor.kafka.dlq-digest-key") and passes it to PayloadDigester.fromBase64Key with the label `payconductor.kafka.dlq-digest-key (env PAYCONDUCTOR_DLQ_DIGEST_KEY)`. In application.yml, add `payconductor.kafka.dlq-digest-key: ${PAYCONDUCTOR_DLQ_DIGEST_KEY:}` and `logging.structured.format.console: logstash` in kafka-pipeline/src/main/java/io/payconductor/pipeline/infrastructure/dlq/DeadLetterQueueConsumer.java, kafka-pipeline/src/main/java/io/payconductor/pipeline/infrastructure/config/DlqDigestConfig.java and kafka-pipeline/src/main/resources/application.yml (test: kafka-pipeline/src/test/java/io/payconductor/pipeline/infrastructure/dlq/DeadLetterQueueConsumerIT.java, kafka-pipeline/src/test/java/io/payconductor/pipeline/infrastructure/dlq/DeadLetterQueueConsumerFailureIT.java, kafka-pipeline/src/test/java/io/payconductor/pipeline/infrastructure/dlq/AbstractKafkaPipelineIT.java)

**Checkpoint**: US1 is complete. Payloads never reach the logs, on the success path or the failure
path, and DLQ consumption semantics are unchanged.

---

## Phase 4: User Story 2 - Verify a record against its log line (Priority: P2)

**Goal**: an engineer can fetch the record at the logged coordinates and confirm its digest and
the key fingerprint with standard tools.

**Independent Test**: follow the runbook against a record consumed locally, and check that the
computed digest and fingerprint equal the logged ones.

The digest and fingerprint behaviour is already tested by T002 (RFC vectors, rotation) and T004
(an independent HMAC over the raw bytes, including non-UTF-8). This phase adds the operator
procedure.

- [X] T005 [US2] Add an operations section, "Verifying a DLQ digest", with the quickstart runbook (SC-005): check the key fingerprint with base64 -d, shasum -a 256 and cut -c1-8; fetch the exact value bytes with kcat -f '%s'; compute openssl dgst -sha256 -mac HMAC -macopt hexkey:<hex key>. Run every command end to end against the docker-compose broker: produce a record, let a locally run kafka-pipeline log it, then reproduce its digest and fingerprint. If kcat isn't installed, run it from the edenhill kcat Docker image, tag 1.7.1. Correct both files if a command differs, and record the commands and their output in the unit report in README.md and specs/001-dlq-safe-logging/quickstart.md

**Checkpoint**: US2 is complete. An engineer can verify a logged digest from a single line.

---

## Phase 5: User Story 3 - The service refuses to run without a valid digest key (Priority: P3)

**Goal**: a missing, blank, malformed or short key fails startup before any record is consumed,
the error names the setting, and the value never appears in output.

**Independent Test**: start the real application with each bad key, and assert that it fails with
`InvalidDigestKeyException` of the expected `Reason` and that no output contains the value.

- [X] T006 [US3] Add key validation to PayloadDigester.fromBase64Key and add InvalidDigestKeyException, per data-model.md key validation, research R4 and R9, and contracts/configuration.md (FR-007, FR-008, FR-009). TESTS FIRST. In PayloadDigesterTest: null, "", three spaces and a lone newline give MISSING; not-base64-<random>, a valid key with an inner space and one with an inner line break give NOT_BASE64; a random 31-byte key gives TOO_SHORT; a random 32-byte key with a surrounding space and a trailing newline is accepted, with the same fingerprint as without them. Each rejection asserts the message contains the label plus "base64" or "32 bytes", the cause is null, and no 4-character piece of the supplied value appears. DigestKeyStartupFailureIT runs SpringApplicationBuilder(KafkaPipelineApplication.class) with DataSource, HibernateJpa and Flyway auto-config excluded. It passes the key as a command-line argument: an empty value, whitespace only, not-base64-<random>, and a random 31-byte key. It asserts the root cause is InvalidDigestKeyException with the expected reason(); the captured output and rendered stack trace contain no supplied value; and kafka-clients' `ConsumerConfig values:` never appears, so no consumer was created (SC-004, US3 AS1 to AS3). Before this task, the root cause is an IllegalArgumentException from SecretKeySpec or the base64 decoder, and the decoder's message quotes key characters. THEN THE CHANGE: InvalidDigestKeyException(Reason, String), where Reason is MISSING, NOT_BASE64 or TOO_SHORT, with no cause constructor. fromBase64Key does strip(), rejects null or empty, decodes with the strict Base64.getDecoder() and catches its exception without chaining it, then rejects fewer than 32 bytes, using the messages in contracts/configuration.md in kafka-pipeline/src/main/java/io/payconductor/pipeline/domain/dlq/PayloadDigester.java and kafka-pipeline/src/main/java/io/payconductor/pipeline/domain/dlq/InvalidDigestKeyException.java (test: kafka-pipeline/src/test/java/io/payconductor/pipeline/domain/dlq/PayloadDigesterTest.java, kafka-pipeline/src/test/java/io/payconductor/pipeline/infrastructure/config/DigestKeyStartupFailureIT.java)

**Checkpoint**: all user stories work, and the key is fail-fast and never echoed.

---

## Phase 6: Polish & Cross-Cutting Concerns

- [X] T007 Document the kafka-pipeline configuration (FR-016, contracts/configuration.md). In Getting Started, add `export PAYCONDUCTOR_DLQ_DIGEST_KEY="$(openssl rand -base64 32)"` before the kafka-pipeline spring-boot:run line. Add a kafka-pipeline configuration note: the key is required as base64 of at least 32 random bytes; wrapped output from -base64 64 without -A is rejected; the secret store is the source in deployed environments; provision the secret in every environment before deploying, or the service restarts in a loop; rotate by replacing the key and restarting, with the fingerprint identifying the key; console output is logstash JSON, and a plain-text override must include %kvp or rely on the message text; mvn clean install now needs Docker for the ITs in README.md

---

## Dependencies & Execution Order

- **T001** (setup) comes before any `*IT`, so before T004.
- **T002** (foundational) blocks T003, T004 and T006.
- **US1**:
  - T003 → T004. T004's consumer uses `DlqLogEvent`, and its ITs use `PayloadDigester`.
- **US2**: T005 depends on T004, because it needs the real log line to verify against.
- **US3**: T006 depends on T004, because its startup IT goes through `DlqDigestConfig` and the `application.yml` placeholder.
- **Polish**: T007 depends on T005, because both edit README.md, and on T006, because it documents the final validation messages.
- **Order**: T001 → T002 → T003 → T004 → T005 → T006 → T007.

## Parallel Opportunities

- None worth taking. Each task depends on the one before it, through shared types (T002, T003) or the wiring (T004), or edits the same file (T005 and T007 both edit README.md). T001 could run alongside T002 or T003, but it is a one-line build change.

## Requirement Coverage

| Requirement | Tasks |
|---|---|
| FR-001 | T004 |
| FR-002 | T003, T004 |
| FR-003 | T003, T004 |
| FR-004 | T002, T004 |
| FR-005 | T002 |
| FR-006 | T004 (placeholder with no default), T006 (empty default rejected) |
| FR-007 | T006 |
| FR-008 | T006 |
| FR-009 | T002 (redacted `toString`), T004 (valid key absent from output), T006 (messages, no cause) |
| FR-010 | T003, T004 |
| FR-011 | T003, T004 |
| FR-012 | T003, T004 |
| FR-013 | T003, T004 |
| FR-014 | T004 (FailureIT) |
| FR-015 | T004 (committed offsets on both paths) |
| FR-016 | T007 |
| SC-001 | T004 |
| SC-002 | T002, T004 |
| SC-003 | T004 |
| SC-004 | T006 |
| SC-005 | T005 |
| US1 AS1–AS3 | T003, T004 |
| US2 AS1 | T004, T005 |
| US2 AS2 | T002 |
| US2 AS3 | T004 |
| US3 AS1–AS3 | T006 |
| US3 AS4 | T004 |
