# Implementation Plan: DLQ Payload-Safe Logging

**Branch**: `001-dlq-safe-logging` | **Date**: 2026-11-27 | **Spec**: [spec.md](spec.md)
**Input**: Feature specification from `/specs/001-dlq-safe-logging/spec.md`
**Plan status**: complete

## Summary

`DeadLetterQueueConsumer` logs every dead-lettered record's full payload at ERROR. The listener will
receive the record as `ConsumerRecord<String, byte[]>`, using a `ByteArrayDeserializer` set for this
listener only, so the payload never exists as a `String` and spring-kafka never converts or prints
it. For each record it emits one ERROR event with seven named fields: topic, partition, offset, a
neutralised key, the payload size, an HMAC-SHA-256 digest of the raw bytes, and an 8-hex
fingerprint of the digest key. The same fields are repeated as `key=value` text in the message. The
digest key is read and validated by hand at startup (base64, at least 32 decoded bytes). A bad key
fails the application context before any listener container starts, and the error never echoes
the value. kafka-pipeline's console logging switches to Spring Boot's built-in logstash JSON format,
the same as payment-service.

## Technical Context

**Language/Version**: Java 21  
**Primary Dependencies**: Spring Boot 3.4.2 (spring-kafka 3.3.2, kafka-clients 3.8.1, spring-messaging 6.2.2, Logback with SLF4J 2), Lombok 1.18.48; JDK `javax.crypto` / `java.security` / `java.util.HexFormat` / `java.util.Base64`  
**Storage**: N/A (no persisted state; the existing datasource is untouched)  
**Testing**: JUnit 5, AssertJ, Mockito via spring-boot-starter-test; `OutputCaptureExtension`; JsonPath; Testcontainers 1.20.4 (`org.testcontainers.kafka.ConfluentKafkaContainer` on `confluentinc/cp-kafka:7.7.1`, `PostgreSQLContainer` on `postgres:17-alpine`, matching `docker-compose.yml`); surefire 3.5.2 (unit), failsafe 3.5.2 (`*IT`)  
**Target Platform**: JVM service (`kafka-pipeline`, Spring Boot)  
**Project Type**: Maven multi-module backend; this feature touches one module plus the root README  
**Performance Goals**: no material change. One HMAC-SHA-256 per dead-lettered record, which is negligible at DLQ volume.  
**Constraints**:
- No payload bytes in any log output (FR-001, FR-014).
- No key material in any output (FR-009).
- Consumption semantics unchanged (FR-015).
- No default key in committed files (FR-006).
- The build needs Docker for the ITs.

**Scale/Scope**: 1 listener; 5 new main classes, 4 edited files, 5 test classes and 1 IT base class

## Constitution Check

*GATE: Must pass before Phase 0 research. Re-check after Phase 1 design.*

| Principle / standard | Assessment | Status |
|---|---|---|
| I. Correctness Before Performance | No performance trade-off. Each digest uses a new `Mac` instance (`Mac` isn't thread-safe) instead of a shared cached one. | PASS |
| II. Idempotency Is Mandatory | The consumer only logs. A redelivered record logs again with an identical digest, which is harmless and makes duplicates visible. Retry and commit behaviour is unchanged (FR-015). | PASS |
| III. Transactional Outbox by Default | No database write or Kafka publish is added. | PASS (N/A) |
| IV. Append-Only Ledger | No ledger involvement. | PASS (N/A) |
| V. No Sensitive Data in Logs | This feature implements the principle for the DLQ. The payload is never decoded to text. The key is never logged, and validation errors are built from fixed text without chaining the JDK base64 exception, which quotes key characters. Credentials stay unhardcoded: no default key exists in any committed file. PCI DSS 3.5.1.1 is cited in the spec as needing confirmation against the current v4.0 text. | PASS |
| VI. Hexagonal Boundaries | `PayloadDigester`, `DlqLogEvent`, `InvalidDigestKeyException` and `PayloadDigestException` live in `io.payconductor.pipeline.domain.dlq` and import only JDK types. The Spring wiring is in `infrastructure/config`, and the Kafka types stay in `infrastructure/dlq`. | PASS |
| VII. Production Standard | It uses meaningful exception types (`InvalidDigestKeyException` for startup, `PayloadDigestException` for a JCA failure while digesting), structured logging, and no "simplified" or TODO wording; the stale Phase 2 notes in the consumer Javadoc are rewritten. **Deviation**: no PayConductor exception hierarchy exists in code yet, so both types extend `RuntimeException` directly and are local to the module (see Complexity Tracking). | PASS with recorded deviation |
| Stack | No new dependency, and all test libraries are already declared. **Deviation**: `.claude/CLAUDE.md` fixes "Logback + logstash-logback-encoder". This plan uses Spring Boot 3.4's built-in logstash formatter (`logging.structured.format.console: logstash`), which payment-service already uses (its `application.yml:59` comment mislabels it as the encoder). Cost: no encoder providers, `StructuredArguments` or masking decorators, and extra members can only be added through Boot's `StructuredLoggingJsonMembersCustomizer` (see Complexity Tracking). | PASS with recorded deviation |
| Dependency injection | Constructor injection only, and the `@Configuration` class goes in `infrastructure/config`. | PASS |
| Braces | `} catch (…) {` and `} else {` stay on the same line in every touched file. | PASS |
| Tests | Unit tests (`*Test`, surefire) cover the domain only, with no Spring and no mocks. Every test that starts a Spring context is an `*IT` run by failsafe. The startup-failure IT needs no external infrastructure; the Kafka-touching ITs use Testcontainers, against a real broker plus a Postgres container for the app's datasource. Tests assert behaviour, meaning log output, digests and offsets. Names follow `should_…_when_…`. | PASS |
| Build gate | `mvn clean install` runs surefire and failsafe, and its output is shown before anything is claimed. Docker is already a README prerequisite. | PASS |
| Phase scope | Phase 1. No dead-letter store and no retry classification. | PASS |
| Plan review | Full path: fresh reviewers. Round 1 NO_GO (3 blockers resolved); round 2 GO. | PASS |
| Commits | Conventional Commits with the `kafka-pipeline` scope, and no AI trailer. | PASS |

## Design Decision

**Chosen**: Pragmatic balance, with the fields also written as `key=value` message text (Gate 2, 2026-11-27)

The design has five parts:
- **Framework-free core** in `domain/dlq`:
  - `PayloadDigester` validates the key, computes the HMAC and the fingerprint.
  - `DlqLogEvent` builds the event from coordinates, key and value: markers, key neutralisation, the ordered field map and the message text.
  - `InvalidDigestKeyException`, for startup key validation.
  - `PayloadDigestException`, for JCA failures.
- **`DlqDigestConfig`** (`infrastructure/config`) reads `payconductor.kafka.dlq-digest-key` by hand and builds the `PayloadDigester` bean. A bad key fails the bean during singleton creation, before any listener container starts.
- **`DeadLetterQueueConsumer`**:
  - Keeps its topic, group and Boot container factory.
  - Overrides `value.deserializer` to `ByteArrayDeserializer` for this listener only, in its listener endpoint's consumer properties (revised in review round 1: first set in its own `@KafkaListener(properties=…)`; see research.md R2, "Correction (review round 1)").
  - Is a plain `MessageListener<String, byte[]>`, registered by `DlqListenerConfig` (`infrastructure/config`) as an endpoint on Boot's container factory, so the container calls `onMessage` directly. With no messaging adapter, neither spring-kafka's DEBUG `Processing [...]` line nor spring-messaging's TRACE `Arguments: [...]` line is written, and no conversion exception can carry the payload (revised in review round 1: first a `@KafkaListener` method taking a single `ConsumerRecord<String, byte[]>`, so spring-kafka set `conversionNeeded=false`; that closed the DEBUG line but not the TRACE line).
  - Logs one ERROR event through SLF4J's fluent API: seven `addKeyValue` fields plus a message that repeats them as `key=value` text. That is the addition chosen at Gate 2, so a plain-text profile still carries every field.
- **`application.yml`**:
  - adds `logging.structured.format.console: logstash`;
  - adds `payconductor.kafka.dlq-digest-key: ${PAYCONDUCTOR_DLQ_DIGEST_KEY:}`, whose empty default is rejected at startup.
- **`kafka-pipeline/pom.xml`** binds failsafe. Its version and executions come from the parent's pluginManagement. The module sets `<classesDirectory>${project.build.outputDirectory}</classesDirectory>`, because `spring-boot-maven-plugin` repackages the module jar at `package` and failsafe would otherwise put that jar on the IT classpath. The Testcontainers ITs prove the guarantees through the real broker, container, error handler and commit path.

### Rejected designs

| Design | What it offered | Why rejected |
|---|---|---|
| A. Smallest change | One new class and three edits. No pom change: the Testcontainers test is named `*Test` so surefire runs it. | The consumer builds its own digester from `@Value`, so FR-014 fault injection needs a spy rather than a bean override. The exception sits nested in the digester. It has no failure-path IT through the real retry and give-up logging. |
| B. Clean architecture | A full hexagonal split (about 21 main files): value objects, sealed `PayloadIdentity` and `RecordKey`, in/out ports, a use case, a dedicated container factory, a startup-error explainer (`FailureAnalyzer`) and a new logger name. | Heavy for the size of the fix. The dedicated container factory is the one change that could drift from Boot's ack, commit and error-handler settings (an FR-015 risk). The logger rename breaks existing alert rules. The ports have no second implementation in this phase. |

## Project Structure

### Documentation (this feature)

```text
specs/001-dlq-safe-logging/
├── spec.md
├── plan.md              # This file
├── research.md          # Phase 0: decisions R1–R12
├── data-model.md        # Phase 1: PayloadDigester, DlqLogEvent, markers, key rules
├── quickstart.md        # Phase 1: local run, digest verification runbook
├── contracts/
│   ├── dlq-log-event.md # Operator-facing log event contract
│   └── configuration.md # Required digest-key setting
├── checklists/
│   └── requirements.md
└── tasks.md             # Phase 2 (keel:tasks)
```

### Source Code (repository root)

```text
kafka-pipeline/
├── pom.xml                                              # EDIT: bind maven-failsafe-plugin (classesDirectory)
├── src/main/java/io/payconductor/pipeline/
│   ├── domain/dlq/
│   │   ├── PayloadDigester.java                         # NEW: key validation, HMAC, fingerprint
│   │   ├── DlqLogEvent.java                             # NEW: record; markers, neutralisation, fields(), message()
│   │   ├── InvalidDigestKeyException.java               # NEW: startup key validation failure (Reason)
│   │   └── PayloadDigestException.java                  # NEW: JCA failure while digesting
│   └── infrastructure/
│       ├── config/
│       │   └── DlqDigestConfig.java                     # NEW: @Configuration, PayloadDigester bean
│       └── dlq/
│           └── DeadLetterQueueConsumer.java             # EDIT: byte[] record, digester, fluent log
├── src/main/resources/application.yml                   # EDIT: digest-key placeholder, structured logging
└── src/test/java/io/payconductor/pipeline/
    ├── domain/dlq/
    │   ├── PayloadDigesterTest.java                     # unit (surefire)
    │   └── DlqLogEventTest.java                         # unit (surefire)
    └── infrastructure/
        ├── config/
        │   └── DigestKeyStartupFailureIT.java           # Spring context, no broker or Docker (failsafe)
        └── dlq/
            ├── AbstractKafkaPipelineIT.java             # shared containers, dynamic properties, output helpers
            ├── DeadLetterQueueConsumerIT.java           # Testcontainers Kafka + Postgres (failsafe)
            └── DeadLetterQueueConsumerFailureIT.java    # Testcontainers Kafka + Postgres (failsafe)
README.md                                                # EDIT: Getting Started adds `export PAYCONDUCTOR_DLQ_DIGEST_KEY="$(openssl rand -base64 32)"` before the kafka-pipeline run; new configuration note: required key, generation, provision before deploy
```

**Structure Decision**: this creates kafka-pipeline's first `domain` package, following
payment-service's `domain` / `infrastructure/config` split (`payment-service/.../domain/model`,
`payment-service/.../infrastructure/config/KafkaConfig.java`). Only the code this feature needs is
added; there are no ports.

## Complexity Tracking

| Violation | Why Needed | Simpler Alternative Rejected Because |
|-----------|------------|-------------------------------------|
| `InvalidDigestKeyException` and `PayloadDigestException` extend `RuntimeException` directly, local to kafka-pipeline, instead of a PayConductor hierarchy type (Principle VII) | No PayConductor exception hierarchy or shared module exists in code (only JDK exceptions are used repo-wide). Startup validation needs a meaningful, specific type now. | Creating a shared `common` module with a root `PayConductorException` touches the reactor, every module's dependencies and the build, which is out of scope for a log fix. Reusing `IllegalArgumentException` or `IllegalStateException` loses the meaning. Re-parent both types when the shared hierarchy lands. |
| Spring Boot's built-in logstash formatter instead of `logstash-logback-encoder` (Engineering Standards, Stack) | Named, searchable fields (FR-013) without adding a dependency that no module uses. It matches payment-service's existing logging config. | Adding `logstash-logback-encoder` to one module would leave the repo with two JSON logging setups. Moving both modules to the encoder is a separate, repo-wide decision. |

## Plan Review

### Round 1 (2026-11-27)

**Verdict**: NO_GO

<details>
<summary>Reviewer output (verbatim)</summary>

## 1. Critical flaws

**C1. Failsafe can't load the application classes, so the ITs and the build gate fail.** Affects `plan.md` (Design Decision, `kafka-pipeline/pom.xml` bullet; Project Structure, `pom.xml # EDIT: bind maven-failsafe-plugin`) and `research.md` R10 ("the module only has to declare the plugin").
- The parent `pom.xml:136-148` manages failsafe's executions only. It sets no `classesDirectory`.
- `kafka-pipeline/pom.xml` declares `spring-boot-maven-plugin`, so the parent's `repackage` execution (`pom.xml:162-168`) runs at `package` and replaces the module jar with the `BOOT-INF/classes` layout.
- When `classesDirectory` is unset, failsafe puts the project's artifact jar on the IT classpath instead of `target/classes`. The ITs then can't find `@SpringBootConfiguration`, `KafkaPipelineApplication` or `application.yml`. Both ITs fail, and so does `mvn clean install`.
- `spring-boot-starter-parent` sets `<classesDirectory>${project.build.outputDirectory}</classesDirectory>` for exactly this reason (local `spring-boot-starter-parent-3.4.5.pom:104-106`). This repo doesn't inherit from that parent.
- The plan's claim is wrong, and tasks generated from it would leave the setting out.

**C2. `neutralise` maps `"` and `<` to themselves.** Affects `research.md` R7 (bullets 2–3) and `data-model.md` (DlqLogEvent, `neutralise` row: "`"` becomes `"` and `<` becomes `<`"). I checked the bytes: neither file has a backslash or `<` form there.
- As written, a key containing `"` breaks out of `dlq_record_key="…"` in `message()`. It can forge `dlq_payload_digest=…` or any other pair in the plain-text copy, which breaks FR-012. It also contradicts the `data-model.md` `message()` row ("no further escaping needed because `neutralise` already escaped `"`").
- A real key `<absent>` renders the same as the null-key marker, which breaks FR-011. It also defeats R7's own stated reason for escaping `<`.
- Tasks and `DlqLogEventTest` cases copied from these artifacts would build the bug in.

**C3. `DeadLetterQueueConsumerFailureIT` has no fault-injection mechanism and no context isolation.** Affects `plan.md` (Design Decision; Rejected designs row A, "bean override") and `research.md` R10.
- (a) `PayloadDigester` is a `final class` (`data-model.md`), so a test-configuration subclass can't override it. The only workable override is a Mockito inline mock (`@MockitoBean`, Mockito 5 from starter-test). The plan names neither the mechanism nor the exception it injects.
- (b) The Spring 6.2.2 test context cache keeps earlier contexts alive, with their listener containers still running. The bean override gives FailureIT a second context. Both contexts' consumers join group `kafka-pipeline-dlq` on `payment.events.dlq`, which is auto-created with one partition. The partition can go to the healthy consumer. The FR-014 proof then either flakes or passes without the failure path having run, and each IT's captured output can include the other context's logs.

## 2. Missing assumptions

- **`digestHex` failure type**: `Mac.getInstance` and `init` throw checked exceptions on every call (R8, a new `Mac` per call). `data-model.md` (PayloadDigester `digestHex` row) doesn't say what they are wrapped in. Principle VII forbids a raw `RuntimeException`.
- **IT producer output**: with `org.springframework.kafka` at TRACE (R10), `KafkaTemplate` logs `"Sending: "` and `"Sent: " + KafkaUtils.format(producerRecord)`, and the default formatter is `ProducerRecord::toString` (spring-kafka 3.3.2 `KafkaUtils.java:66`, `KafkaTemplate.java:829,854`). A String-valued template prints the payload into the captured output, and the leak assertion fails for the wrong reason. Assume the ITs send through a raw `KafkaProducer<String, byte[]>` with `ByteArraySerializer`, which the non-UTF-8 corpus needs anyway, or send before the capture window opens.
- **"Absent key" startup case**: `quickstart.md` tells developers to `export PAYCONDUCTOR_DLQ_DIGEST_KEY`, and `PAYCONDUCTOR_KAFKA_DLQ_DIGEST_KEY` (R4 note) also outranks `application.yml`. `DigestKeyStartupFailureTest` must pass an explicit empty `--payconductor.kafka.dlq-digest-key=` for the "missing" case. With the `application.yml` placeholder in place, a truly null property can't happen at runtime, so the null branch is covered only by `PayloadDigesterTest`.
- **Corpus vs. logged metadata**: SC-001's 16-character-window rule (R11) gives false failures in two cases:
  - A JSON payload contains the record key (realistic `payment.events` payloads carry the payment ID, which is the key), the topic name, or logstash member names. Those strings appear in the logged line.
  - The empty payload: its hex or base64 form (`""`) matches every line.
- **Placeholder residual (FR-008, SC-004)**: `environment.getProperty` resolves placeholders recursively in the substituted env value. A malformed value containing `${…}` fails inside Spring's placeholder resolver, whose message quotes the value, before `fromBase64Key` runs. No base64 key can contain `$`, `{` or `}`, so record this as an accepted residual risk rather than leave it unstated.
- **Rollout order**: the secret must be provisioned in every environment before the deploy, or kafka-pipeline crash-loops on startup. `contracts/configuration.md` and the README edit don't say so.

## 3. Revised plan (deltas only)

1. **`kafka-pipeline/pom.xml`** (fixes C1): declare `maven-failsafe-plugin` with `<configuration><classesDirectory>${project.build.outputDirectory}</classesDirectory></configuration>`. Correct the R10 sentence "the module only has to declare the plugin".
2. **`research.md` R7 and `data-model.md` `neutralise`** (fixes C2): state the exact outputs, for example `"` → `\"` and `<` → `<`, alongside `\` → `\\`. Add `DlqLogEventTest` cases:
   - key `<absent>` must not render as `ABSENT`;
   - a key such as `x" dlq_payload_digest=00 dlq_record_key="y` must leave `message()` with exactly seven parseable pairs;
   - a key with CR, LF, NEL and U+2028 must produce no line break in the output.
3. **`DeadLetterQueueConsumerFailureIT`** (fixes C3):
   - Inject the failure with `@MockitoBean PayloadDigester`, with `digestHex` throwing a payload-free exception. Alternatively, make the digester non-final behind a small interface and say so.
   - Put `@DirtiesContext(classMode = AFTER_CLASS)` on `AbstractKafkaPipelineIT`, or on each IT class, so no two listener contexts share the group at once.
   - Assert positive evidence that the failure path ran: the `Backoff … exhausted for payment.events.dlq-0@<offset>` line, and a committed offset of `<offset>+1` (FR-015).
4. **`data-model.md` PayloadDigester**: name the type `digestHex` throws on a `GeneralSecurityException`. Use a meaningful type with fixed text and no value bytes.
5. **`DigestKeyStartupFailureTest`**:
   - Use an explicit empty argument for "missing".
   - Use distinctive invalid values, so the no-echo assertion can't pass or fail by coincidence.
   - Either rename it `DigestKeyStartupFailureIT` (failsafe) or classify it in the Tests row as a context test without external infrastructure. The constitution's unit-test rule is "no Spring context", and a Spring test named `*Test` in surefire reads as a unit test.
6. **IT log levels (R10)**: also set `io.payconductor` to TRACE, so the "no event at any level" claim covers the consumer's own logger.
7. **IT corpus (R11)**:
   - Build payloads from random alphanumerics plus the marker, with no record key, topic or log field names inside them.
   - Apply the full hex and base64 form checks only to payloads of 16 bytes or more.
   - Add dead-letter headers (`kafka_dlt-exception-message`, `kafka_dlt-exception-stacktrace`) carrying a separate header marker, for the "Dead-letter headers" edge case.
   - Add the `Arrays.toString(bytes)` decimal rendering to the forbidden forms. That is how kafka-clients' `RecordHeader.toString` prints header values.
8. **`PayloadDigesterTest`**: add an RFC 4231 vector whose key is at least 32 bytes (test cases 6 and 7 use a 131-byte key). Then SC-002 doesn't rest only on comparing the JDK `Mac` with itself.
9. **`plan.md` Constitution Check, Stack row**: `.claude/CLAUDE.md` fixes "Logback + logstash-logback-encoder". The plan uses Boot's built-in logstash formatter, following payment-service, whose `application.yml:59` comment mislabels it as the encoder. Record this as a stack alternative and name its cost: no encoder providers, `StructuredArguments` or masking decorators, and the field set can only be extended through Boot's customizer.
10. **`research.md` R10 rationale**: Boot 3.4.2's `EnableTransactionManagementConfiguration` is `@ConditionalOnBean(TransactionManager.class)`. With the DB excluded, `@Transactional` is never proxied and the outbox poll wouldn't fail. Keep Postgres in the ITs for fidelity to production, but correct the reason.
11. **`contracts/configuration.md` and the README edit**: add "provision the secret in every environment before deploying". Record the `${…}` placeholder residual risk.

## 4. Verdict

NO_GO: three blockers, each cheap to fix. The failsafe/repackage classpath problem (C1) breaks the build gate. The identity escapes for `"` and `<` (C2) break FR-011 and FR-012. The FailureIT has no injection mechanism or context isolation (C3), so the FR-014 proof is unreliable. Everything else holds up against the sources: the R1 deserializer override, R2 `conversionNeeded=false`, the R3 metadata-only formatters and the R5 logstash key-value output.

</details>

**Dispositions**:
- C1 (failsafe classpath after repackage): resolved. The module pom sets `classesDirectory` to `${project.build.outputDirectory}` (Design Decision, Project Structure, R10).
- C2 (identity escapes for `"` and `<`): resolved. The escapes had been decoded into literal characters when the files were written. They are rewritten with the backslash forms (R7, data-model `neutralise`/`message`), and three pinning test cases are added (R7).
- C3 (FailureIT injection and isolation): resolved. `@MockitoBean PayloadDigester` throws `PayloadDigestException`. Each IT class gets its own topic and group, the base class carries `@DirtiesContext(AFTER_CLASS)`, and the test asserts that the failure path ran (the "exhausted" line plus the committed offset) (R10).
- Missing assumptions: resolved.
  - `PayloadDigestException` for JCA failures (R8, R9, data-model).
  - A raw `KafkaProducer<String, byte[]>` in the ITs (R10).
  - An explicit empty argument for "missing" (R4, R10).
  - Corpus rules (R11).
  - The placeholder residual risk (R4, configuration contract).
  - Provisioning before deploy (configuration contract, README).
- Deltas 5–11: resolved.
  - `DigestKeyStartupFailureIT` is in failsafe.
  - `io.payconductor` logs at TRACE in the ITs.
  - Corpus and headers (R11).
  - RFC 4231 cases 6/7 (R8).
  - Stack deviation recorded (Constitution Check, Complexity Tracking).
  - R10 rationale corrected.
  - Rollout note added.

### Round 2 (2026-11-27)

**Verdict**: GO

<details>
<summary>Reviewer output (verbatim)</summary>

## 1. Critical flaws

None. The round-1 blockers are closed, and the revision adds no new one.

- **C1, resolved.** `plan.md` (Design Decision, `kafka-pipeline/pom.xml` bullet; Project Structure) and `research.md` R10 now set failsafe's `classesDirectory` to `${project.build.outputDirectory}`. With that set explicitly, failsafe puts `target/classes` on the IT classpath, not the repackaged artifact jar. The parent `pom.xml:136-148` supplies the version and the default execution, and a plugin-level `<configuration>` in the module merges with them.
- **C2, resolved.** `research.md` R7 and `data-model.md` (DlqLogEvent, `neutralise` and `message()` rows) now hold the literal escaped forms: `\` becomes `\\`, `"` becomes `\"`, and `<` becomes the six characters `<`. Because `\` itself is escaped, the mapping is injective:
  - no real key can render as `<absent>` or `<null>`;
  - no real key can close the quoted `dlq_record_key` value.
  The three pinning tests in R7 lock this in.
- **C3, resolved.** `research.md` R10 now specifies `@MockitoBean PayloadDigester`.
  - Spring 6.2's bean override replaces the `DlqDigestConfig` factory-method definition, and Mockito 5's inline mock maker handles the final class.
  - Each IT class has its own topic and group, and the base carries `@DirtiesContext(AFTER_CLASS)`. `@DirtiesContext` is `@Inherited`, so the subclasses get it. Together these remove the shared-partition race and the cross-context output.
  - The "Backoff … exhausted" line and the committed offset at `<offset>+1` give positive evidence that the failure path ran.

## 2. Missing assumptions

- **Empty command-line value for the "missing" case** (`research.md` R4 and R10):
  - The case depends on spring-core 6.2.2's `SimpleCommandLineArgsParser` accepting `--payconductor.kafka.dlq-digest-key=` with an empty value. Older Spring versions rejected empty option values with `IllegalArgumentException("Invalid argument syntax: " + arg)`, and that message also names the setting.
  - If that path still exists, a test that only checks "startup fails and the error names the setting" passes for the wrong reason.
  - Check the parser source during implementation. Assert that the root cause is `InvalidDigestKeyException` with the expected `reason()` (`MISSING`, `NOT_BASE64`, `TOO_SHORT`), not only that the message contains the setting.
- **Blank case in the startup IT** (`research.md` R10): the spec lists "blank" separately from "absent" (US3 Independent Test, SC-004). R10's matrix has only empty, a random 31-byte key and `not-base64-<random>`. Add a whitespace-only value, so `strip()` is exercised through the real property path.
- **The kafka-clients log level is load-bearing** (`research.md` R10, "Log levels in ITs"):
  - The rationale "its record rendering is size-only" is wrong for the producer. kafka-clients `KafkaProducer.doSend` logs `ProducerRecord.toString()` at TRACE, and `RecordHeaders`/`RecordHeader.toString` print header values as `Arrays.toString(bytes)`.
  - With `org.apache.kafka` at TRACE, the ITs' own raw producer would print the header marker in exactly the decimal form R11 forbids. The leak assertion would then fail for the wrong reason.
  - Record DEBUG-or-lower for `org.apache.kafka` as a requirement of the header assertion. Payload values print there as `[B@…`, so payloads can't cause a false positive.
- **Container lifecycle** (`research.md` R10, "started once per JVM"):
  - This requires the singleton-container pattern: start the containers statically in `AbstractKafkaPipelineIT`, without `@Testcontainers` or `@Container`.
  - With `@Container` on a static base field, the Testcontainers extension stops and restarts the containers for every class. Depending on extension order, it can stop the broker before `@DirtiesContext` closes the context, which adds consumer-close timeouts and error lines to the captured output.
- **JCA failures at construction** (`data-model.md`, key validation row 4; `research.md` R8):
  - `MessageDigest.getInstance("SHA-256")` for the fingerprint and the fail-fast `Mac.getInstance("HmacSHA256")` both declare a checked `NoSuchAlgorithmException`.
  - No `InvalidDigestKeyException.Reason` fits that failure, and the artifacts don't name a wrapper type, so tasks could fall back to a raw `RuntimeException` (Principle VII).

## 3. Revised plan (deltas only)

1. **`DigestKeyStartupFailureIT`** (`research.md` R10):
   - Assert the root-cause type and `Reason` for each case.
   - Add the whitespace-only case.
   - Check during implementation that the empty argument parses. If it doesn't, a system property set and cleared around the run also outranks the environment.
2. **`DeadLetterQueueConsumerFailureIT`** (`research.md` R10): state that R11's full leak assertions run over this class's captured output, in addition to the positive-evidence checks. The checks cover the payload marker, the header marker, the 16-byte windows, and the hex, base64 and decimal forms. FR-014 is why the class exists.
3. **FailureIT setup** (`research.md` R10, Fault injection):
   - Stub `digestHex` before producing. Use a non-null value, because a tombstone never calls `digestHex`.
   - `@MockitoBean` resets after each test method, so the method must wait for the "exhausted" line and the commit before it returns.
4. **Log-level rationale** (`research.md` R10, "Log levels in ITs"): replace the kafka-clients reason as described in section 2.
5. **Container pattern** (`research.md` R10): name the singleton-container pattern for `AbstractKafkaPipelineIT`.
6. **Construction-time wrapper** (`data-model.md`, key validation row 4): name `PayloadDigestException`, with fixed text, as the wrapper for construction-time `NoSuchAlgorithmException`.
7. **Type count**:
   - `data-model.md` line 3 says "All three live in", but it lists four types.
   - The "Framework-free core" bullet in `plan.md` Design Decision omits `PayloadDigestException`.
   Align both with Project Structure.
8. **README edit** (`plan.md`, Project Structure, `README.md` comment): FR-016 requires local-run instructions. Say that the Getting Started step running `mvn -pl kafka-pipeline spring-boot:run` gains `export PAYCONDUCTOR_DLQ_DIGEST_KEY="$(openssl rand -base64 32)"`, as in `quickstart.md`.
9. **Optional, FR-015**: `DeadLetterQueueConsumerIT` also asserts that the group's committed offset reaches the last offset + 1 on the success path. Commit behaviour is then checked on both paths.

## 4. Verdict

GO: C1–C3 are resolved and the revision introduces no blocker. The remaining items are test-precision and wording deltas that task generation can absorb.

</details>

**Dispositions**:
- none: no blockers (GO).
- Non-blocking deltas 1–9, all applied:
  - startup IT asserts the `Reason`, adds a whitespace-only case, and relies on the empty-argument parsing verified in spring-core 6.2.2 (R10);
  - FailureIT runs the full leak assertions, stubs before producing and waits inside the method (R10);
  - `org.apache.kafka` at DEBUG is a requirement (R10);
  - singleton-container pattern (R10);
  - construction-time `PayloadDigestException` (R8, data-model);
  - type count aligned (data-model, Design Decision);
  - README Getting Started export (Project Structure);
  - success-path commit assertion (R10).
