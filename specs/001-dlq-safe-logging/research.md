# Research: DLQ Payload-Safe Logging

Phase 0 decisions for [plan.md](plan.md). Where a decision rests on framework behaviour, the source
was read from the jars resolved for this build: spring-kafka 3.3.2, spring-messaging 6.2.2,
spring-boot 3.4.2 and spring-boot-autoconfigure 3.4.2 sources in `~/.m2`.

## R1. How the listener receives the exact bytes

- **Decision**: Override `value.deserializer` to `org.apache.kafka.common.serialization.ByteArrayDeserializer`
  for this listener only, in the consumer properties of its listener endpoint. Keep the key on
  Boot's default `StringDeserializer`. The listener receives `ConsumerRecord<String, byte[]>`
  (`DeadLetterQueueConsumer.onMessage`).
  - Revised in review round 1: the override was first the listener's own
    `@KafkaListener(properties = …)` on an `onDeadLetter(ConsumerRecord<String, byte[]> record)`
    method. See R2, "Correction (review round 1)".
- **Rationale**:
  - The module configures no deserializers, so Boot defaults to `StringDeserializer`, which decodes
    lossily: non-UTF-8 bytes become U+FFFD. Re-encoding a decoded `String` can't reproduce the wire
    bytes, which breaks FR-003, FR-004 and US2 AS3.
  - `ByteArrayDeserializer` never throws, and a `null` value stays `null` (a tombstone).
  - The endpoint's consumer properties override the consumer factory's settings for this listener
    only. The container factory copies them into the container properties
    (`AbstractKafkaListenerContainerFactory.initializeContainer`), and the container passes them to
    `DefaultKafkaConsumerFactory.createConsumer`, which supports overrides. That is the same path
    the annotation's `properties` attribute took; the KafkaListener Javadoc says it supersedes
    same-named factory properties.
  - Boot's `kafkaListenerContainerFactory`, ack mode (BATCH), group and error handler stay as they
    are (FR-015).
  - If the override were ever lost, assigning `record.value()` to `byte[]` throws a
    `ClassCastException` that names only classes. It doesn't silently re-encode the value.
- **Alternatives**:
  - A dedicated `ConsumerFactory<String, byte[]>` and container factory: rejected. It's a second
    place where ack and commit settings can drift from Boot's (design B).
  - A global `spring.kafka.consumer.value-deserializer`: rejected. It changes the default for
    every future listener in the module.

## R2. Closing spring-kafka's DEBUG `Processing [message]` leak

- **Decision**: The listener is a plain `MessageListener<String, byte[]>` that the container calls
  directly, so no messaging adapter exists to write the `Processing [...]` line.
  - Revised in review round 1: the decision was first a `@KafkaListener` method with exactly one
    parameter, a `ConsumerRecord`, returning `void`, with no `@Payload` or `@Header` parameters.
    The rationale below is for that signature, which closed this DEBUG line but not
    spring-messaging's TRACE line. See "Correction (review round 1)".
- **Rationale**:
  - `RecordMessagingMessageListenerAdapter.onMessage` logs `"Processing [" + message + "]"` at
    DEBUG, where `message` is the converted Spring `Message`.
  - With the pre-feature `@Payload String`, that line prints the full payload and every header. That
    includes dead-letter headers such as the exception message, which can quote payload fragments.
  - When every parameter is non-convertible and the return type is `void`,
    `MessagingMessageListenerAdapter` sets `conversionNeeded=false`. The adapter then logs
    `NULL_MESSAGE`: no payload and no headers.
  - Separately, spring-messaging 6.2.2's `GenericMessage.toString` prints `byte[N]` for `byte[]`
    payloads, so even a reintroduced conversion wouldn't print the bytes. It would still print the
    headers, though, so a guard is kept: the ITs run with `org.springframework.kafka` at TRACE.
- **Alternatives**:
  - Raise `org.springframework.kafka.listener.adapter` to INFO in `application.yml`: rejected. It
    relies on a log level anyone can lower, rather than on the code's structure.
- **Correction (review round 1)**: the single-`ConsumerRecord` signature closed only the DEBUG
  line. A `@KafkaListener` method still runs through spring-messaging 6.2.2's
  `InvocableHandlerMethod.invoke` (lines 116-117, logger `org.springframework.messaging.handler.HandlerMethod`),
  which logs `"Arguments: " + Arrays.toString(args)` at TRACE. For this listener that is
  `ConsumerRecord.toString()` (kafka-clients 3.8.1), which prints every header as
  `RecordHeader(key = …, value = <Arrays.toString(bytes)>)` and the raw, un-neutralised key. The
  value printed only as `[B@…`, but the dead-letter headers and the key leaked (spec edge case
  "Dead-letter headers", FR-012). The ITs missed it because `org.springframework.messaging` wasn't
  at TRACE.
  - **Closed structurally**: `DeadLetterQueueConsumer` is now a plain
    `MessageListener<String, byte[]>`, registered by `DlqListenerConfig` (`infrastructure/config`,
    a `KafkaListenerConfigurer`) as a `KafkaListenerEndpoint` with no factory. The registrar
    resolves Boot's `kafkaListenerContainerFactory`, as it does for an annotated listener, and the
    container calls `onMessage` directly. No handler-method adapter exists, so neither the TRACE
    `Arguments:` line nor the DEBUG `Processing [...]` line can be written at any level.
  - **Unchanged**: the topic and group placeholders; R1's value-deserializer override, now set in
    the endpoint's consumer properties, which the factory applies as it applied the annotation's
    `properties`; Boot's factory, ack mode and default error handler (R3). Listener exceptions now
    reach the error handler wrapped by the container (`ListenerExecutionFailedException: Listener
    failed`) instead of by the adapter. The container id is now `dlq-consumer`, so consumer
    threads are named `dlq-consumer-0-C-1`.
  - **Not inherited**: `AbstractKafkaListenerContainerFactory.createListenerContainer` applies
    `configureEndpoint` (record filter strategy, ack-discarded, reply template, batch-listener
    default) only to an `AbstractKafkaListenerEndpoint`. A `RecordFilterStrategy` bean added later
    would reach annotated listeners through Boot's factory, but not this endpoint. None exists
    today, and the listener sends no replies.
  - **Guard**: the ITs also run `org.springframework.messaging` at TRACE, and
    `DeadLetterQueueConsumerIT` forbids the CR LF key's raw and JSON-escaped forms, since the
    JSON console escapes CR LF and the FORGED-line check alone can't see it there.

## R3. Framework error-handling output (FR-014)

- **Decision**: Add no `CommonErrorHandler` and no custom formatter. Rely on, and test, the
  default `DefaultErrorHandler` path. The consumer adds no catch-all, and its exceptions never
  carry payload.
- **Rationale**:
  - spring-kafka 3.3.2's default record formatter is
    `rec.topic() + "-" + rec.partition() + "@" + rec.offset()` (`KafkaUtils`, line 68). The
    following all use it: `DefaultErrorHandler` ("Failed to handle … with …"),
    `FailedRecordTracker` ("Backoff … exhausted for …"), `SeekUtils` and
    `CommonLoggingErrorHandler`.
  - `ListenerExecutionFailedException` messages never carry the payload. For the plain
    `MessageListener`, the container wraps a listener exception with the fixed message
    `Listener failed` (`KafkaMessageListenerContainer.decorateException`); the consumer's own
    exception is the cause.
    - Revised in review round 1: the `@KafkaListener` method's adapter wrapped it with the method
      signature and the bean's `toString`. See R2, "Correction (review round 1)".
  - The one known payload-bearing path is a `MessageConversionException` quoting
    `GenericMessage [payload=…]`. R2 removes conversion, which closes it.
  - `KafkaUtils.setConsumerRecordFormatter` is a JVM-wide static, so the design doesn't depend on
    setting it. `DeadLetterQueueConsumerFailureIT` proves the default stays metadata-only.
- **Alternatives**:
  - A custom `CommonErrorHandler` whose recoverer logs nothing: rejected. It changes retry and
    commit behaviour (an FR-015 risk) to fix a path that is already clean.

## R4. Reading and validating the digest key (FR-006 to FR-009)

- **Decision**:
  - `DlqDigestConfig` reads `environment.getProperty("payconductor.kafka.dlq-digest-key")` and
    passes it to `PayloadDigester.fromBase64Key(settingLabel, value)`.
  - `application.yml` declares `payconductor.kafka.dlq-digest-key: ${PAYCONDUCTOR_DLQ_DIGEST_KEY:}`.
    The empty default is not a key value. It resolves to "", which startup rejects.
  - Validation order:
    1. `strip()` the value.
    2. Null or empty → `MISSING`.
    3. Decode with the strict `Base64.getDecoder()`, which also rejects inner whitespace and line
       breaks. Failure → `NOT_BASE64`.
    4. Fewer than 32 decoded bytes → `TOO_SHORT`.
  - Messages are the setting label plus fixed text. The JDK's `IllegalArgumentException` is caught
    and **not chained**, because its message ("Illegal base64 character 2d") reveals a key
    character.
  - The decoded array is zero-filled once `SecretKeySpec` has copied it.
  - The "missing" path is tested with an explicit empty `--payconductor.kafka.dlq-digest-key=`
    argument. Because `application.yml` declares the placeholder, a truly null property can't
    happen at runtime, so the null branch is covered by `PayloadDigesterTest` alone.
- **Rationale**:
  - `@ConfigurationProperties` binding and validation failures can render the rejected value
    (`BindException`, `ConfigurationPropertiesBindException`). Reading by hand keeps every message
    under this code's control.
  - The bean is created during `preInstantiateSingletons`. Listener containers start later, in
    `finishRefresh` (SmartLifecycle), so a bad key aborts the refresh before any consumer is
    created (SC-004).
- **Alternatives**:
  - A bare `${PAYCONDUCTOR_DLQ_DIGEST_KEY}` placeholder with no default: rejected. Spring's
    "Could not resolve placeholder" error is less precise, and it skips the blank, base64 and
    length checks' uniform messages.
  - `@Validated @ConfigurationProperties`: rejected for the echo risk above, and because it would
    need a new dependency (`spring-boot-starter-validation`).
- **Note**: relaxed binding also maps `PAYCONDUCTOR_KAFKA_DLQ_DIGEST_KEY` onto the property. Only
  `PAYCONDUCTOR_DLQ_DIGEST_KEY` is documented.
- **Accepted residual risk**: `Environment.getProperty` resolves placeholders inside the
  substituted environment value. A malformed value containing `${…}` would fail inside Spring's
  placeholder resolver, whose message quotes the value, before `fromBase64Key` runs. No base64 key
  can contain `$`, `{` or `}`, so only a value that is already invalid could trigger it. The risk
  is accepted and noted in `contracts/configuration.md`.

## R5. Named fields and log format (FR-002, FR-013)

- **Decision**:
  - Log through SLF4J 2's fluent API:
    `log.atError().setMessage(event.message())`, then `addKeyValue(name, value)` for each of the
    seven fields, then `.log()`.
  - Switch kafka-pipeline's console output to Boot's built-in `logging.structured.format.console: logstash`.
  - The message text repeats the seven fields as `name=value` (the Gate 2 addition).
- **Rationale**:
  - Boot 3.4.2's `LogstashStructuredLogFormatter` writes `ILoggingEvent::getKeyValuePairs` as
    top-level JSON members (source lines 49 and 67-69). The fields are therefore individually
    searchable, with no new dependency.
  - Logback's plain-text default pattern doesn't print key-value pairs unless it includes `%kvp`.
    The message copy keeps FR-002 met in any profile that turns structured output off.
  - payment-service already uses the same setting (`payment-service/src/main/resources/application.yml:56-59`).
- **Cost**: every kafka-pipeline console line becomes JSON, not only the DLQ line, and in JSON
  mode the fields appear twice: as members and inside `message`.
- **Alternatives**:
  - `logstash-logback-encoder` `StructuredArguments`: rejected, because it adds a dependency that
    nothing else in the repo uses.
  - Message text only: rejected, because the fields wouldn't be addressable by name in JSON.

## R6. Field names, types and markers

- **Decision**:
  - Field names, in order: `dlq_topic`, `dlq_partition`, `dlq_offset`, `dlq_record_key`,
    `dlq_payload_size`, `dlq_payload_digest`, `dlq_digest_key_fingerprint`.
  - Every value is a string.
  - A null value logs `<null>` for both size and digest. A null key logs `<absent>`.
  - An empty value logs size `0` and the HMAC of zero bytes.
- **Rationale**:
  - snake_case matches the logstash formatter's own members (`logger_name`, `thread_name`).
  - The `dlq_` prefix avoids collisions with tracing MDC keys and future fields.
  - Uniform string typing stops `<null>` from causing type-mapping conflicts in a log index.
- **Alternatives**: numeric `dlq_payload_size` with JSON `null`: rejected. A key-value pair with a
  null value isn't distinguishable from an absent field in every backend.

## R7. Neutralising the record key (FR-011, FR-012)

- **Decision**: Iterate the key by code point and escape:
  - backslash (`\`) as two backslashes (`\\`);
  - double quote (`"`) as backslash + double quote (`\"`), so the key can sit inside double
    quotes in the message text without ending them;
  - less-than (`<`) as the six characters `\u003c`, so no real key can render as `<absent>`
    or `<null>`;
  - any code point of type CONTROL, FORMAT, LINE_SEPARATOR, PARAGRAPH_SEPARATOR or SURROGATE
    (lone) as `\uXXXX`, per UTF-16 unit.

  Everything else passes through, so UUID keys are unchanged.
- **Rationale**:
  - This covers CR, LF, TAB, NUL, DEL, C1 including U+0085 (NEL), U+2028 and U+2029, bidi
    overrides and zero-width characters. All of them can split or visually forge log lines.
  - JSON encoding already escapes some of these, but the plain-text message must be safe on its
    own.
- **Tests that pin the rules** (`DlqLogEventTest`):
  - a key that is literally `<absent>` doesn't render as the `ABSENT` marker;
  - a key such as `x" dlq_payload_digest=00 dlq_record_key="y` leaves `message()` with exactly
    seven parseable `name=value` pairs, with the original digest intact;
  - a key holding CR, LF, NEL (U+0085), U+2028 and U+2029 produces output with no line break.
- **Alternatives**: dropping control characters: rejected, because it loses information and two
  different keys could render the same.

## R8. Digest and fingerprint computation (FR-004, FR-005)

- **Decision**:
  - The digest is `HmacSHA256` over the exact value bytes, as `HexFormat.of().formatHex(...)`
    (64 lowercase hex characters).
  - A new `Mac` is created and initialised for each call.
  - The fingerprint is the first 8 characters of the lowercase hex SHA-256 of the decoded key
    bytes, computed once at construction.
  - `toString()` exposes only the fingerprint.
- **Rationale**:
  - `Mac` isn't thread-safe, and a listener container can run with concurrency greater than 1.
    Creating one per call is negligible at DLQ volume, and simpler than a `ThreadLocal`.
  - The Java SE spec requires every implementation to support `HmacSHA256` and `SHA-256`.
    Construction calls `MessageDigest.getInstance("SHA-256")` for the fingerprint and
    `Mac.getInstance("HmacSHA256")` once to fail fast. Their checked `NoSuchAlgorithmException` is
    wrapped in `PayloadDigestException` with fixed text ("HMAC-SHA-256 or SHA-256 unavailable in
    this JVM").
  - `Mac.getInstance` and `Mac.init` declare checked `GeneralSecurityException`s on every call.
    `digestHex` wraps them in `PayloadDigestException`, with the fixed message "HMAC-SHA-256
    computation failed" and the JCA exception as cause. JCA messages name algorithms, never input
    bytes, and the payload is passed only to `doFinal`, which throws no checked exception.
- **Independent check** (`PayloadDigesterTest`): RFC 4231 test cases 6 and 7 use a 131-byte key,
  which passes the 32-byte minimum. Asserting their published HMAC-SHA-256 outputs means SC-002
  doesn't rest only on comparing the JDK `Mac` with itself.
- **Alternatives**: a shared synchronized `Mac`: rejected, because it adds contention and gives no
  correctness benefit.

## R9. Exception type

- **Decision**: two module-local types in `domain/dlq`, both extending `RuntimeException`:
  - `InvalidDigestKeyException`, with a `Reason` (`MISSING`, `NOT_BASE64`, `TOO_SHORT`) and a
    `(Reason, String message)` constructor with no cause;
  - `PayloadDigestException`, a `(String message, Throwable cause)` constructor used only for JCA
    failures in `digestHex` (R8).
- **Rationale**:
  - No PayConductor exception hierarchy exists in code, and the constitution forbids a raw
    `RuntimeException`.
  - `Reason` lets tests assert the failure kind without depending on the message wording.
  - The deviation is recorded in the plan's Complexity Tracking.
- **Alternatives**: a shared module with `PayConductorException`: deferred, because it's out of
  scope for this fix.

## R10. Test strategy and the Testcontainers rule

- **Decision**:
  - **Domain unit tests** (surefire): `PayloadDigesterTest` and `DlqLogEventTest`. No Spring, no
    mocks.
  - **Startup failure test** (failsafe): `DigestKeyStartupFailureIT`. It is an `*IT` because it
    starts a Spring context, and the constitution keeps unit tests free of Spring. It needs no
    Docker.
    - It runs the real `KafkaPipelineApplication` through `SpringApplicationBuilder`, with
      DataSource, JPA and Flyway auto-config excluded, and the key passed as a command-line
      argument, which outranks any `PAYCONDUCTOR_DLQ_DIGEST_KEY` on the machine.
    - It needs no broker, because the refresh fails before any container starts.
    - Cases:
      - missing: an explicit empty argument;
      - blank: a whitespace-only value, which exercises `strip()` through the real property path;
      - invalid: distinctive values, for example `not-base64-<random>` and a random 31-byte key, so
        the no-echo assertion can't pass or fail by coincidence.
    - For each case, assert that the root cause is `InvalidDigestKeyException` with the expected
      `reason()`, in addition to checking the message and that the output doesn't echo the value.
    - spring-core 6.2.2's `SimpleCommandLineArgsParser` accepts `--name=` with an empty value; it
      rejects only an empty name. The empty argument therefore reaches `fromBase64Key` and isn't
      rejected by the parser.
  - **Integration tests** (failsafe): `DeadLetterQueueConsumerIT` and
    `DeadLetterQueueConsumerFailureIT`.
    - They run the real application against Testcontainers `ConfluentKafkaContainer("confluentinc/cp-kafka:7.7.1")`
      and `PostgreSQLContainer("postgres:17-alpine")`, the images pinned in `docker-compose.yml`.
    - Properties come from `@DynamicPropertySource`, and a random key is generated per run.
    - The containers live in a shared abstract base, `AbstractKafkaPipelineIT`. They use the
      singleton-container pattern: started in a static initializer, with no `@Testcontainers` or
      `@Container`, and stopped by Testcontainers' Ryuk at JVM exit.
      - The extension's per-class stop/start doesn't apply, so the broker can't stop before
        `@DirtiesContext` closes a context. A stopped broker would add consumer-close timeouts and
        error lines to the captured output.
    - **Isolation**: each IT class sets its own `payconductor.kafka.dlq-topic` and
      `payconductor.kafka.dlq-consumer-group`, and the base class carries
      `@DirtiesContext(classMode = AFTER_CLASS)`. Two cached contexts therefore never share a group
      or a partition, and each class's captured output holds only its own context's logs.
    - **Producing**: test records go through a raw `KafkaProducer<String, byte[]>` with
      `ByteArraySerializer`, never `KafkaTemplate`. Under TRACE, `KafkaTemplate` logs
      `ProducerRecord::toString` ("Sending:" / "Sent:"), which would print the payload and fail the
      leak assertion for the wrong reason.
    - **Fault injection** (`DeadLetterQueueConsumerFailureIT`):
      - `@MockitoBean PayloadDigester`. Mockito 5's inline mock maker, shipped with
        spring-boot-starter-test, mocks the final class.
      - `digestHex` throws `new PayloadDigestException("HMAC-SHA-256 computation failed", null)`,
        and `keyFingerprint` returns a fixed value.
      - Stubs are set before producing. The produced record has a non-null value, because a
        tombstone never calls `digestHex`.
      - `@MockitoBean` resets after each test method, so the method waits for the "exhausted"
        line and the commit before it returns.
      - All of R11's leak assertions run over this class's captured output too: markers, 16-byte
        windows, and hex, base64 and decimal forms. FR-014 is the reason this class exists.
      - Positive evidence that the failure path ran: the
        `Backoff … exhausted for <topic>-0@<offset>` line is present, and the group's committed
        offset reaches `<offset> + 1`, as the default error handler does today (FR-015).
    - **Success path** (`DeadLetterQueueConsumerIT`): the group's committed offset reaches the
      last produced offset + 1. Commit behaviour is checked on both paths (FR-015).
  - **Docker-skip setting**: no `disabledWithoutDocker`. A missing Docker fails the build instead
    of skipping the leak proof.
- **Rationale**:
  - The constitution requires Testcontainers for Kafka and Postgres integration tests.
  - The full application context is used, with a real datasource, to keep the IT context
    close to production: the same JPA, Flyway and transaction auto-configuration. Excluding the DB
    would also work, since Boot 3.4.2's transaction-management config is
    `@ConditionalOnBean(TransactionManager.class)`, but it would test a context that never runs in
    production.
  - Flyway's `fail-on-missing-locations` defaults to false in Boot 3.4.2, and JPA `validate` with
    no entities passes, so an empty Postgres is enough.
  - Failsafe's version and executions are already declared in the parent's pluginManagement
    (`pom.xml:136-143`). The module declares the plugin and sets
    `<classesDirectory>${project.build.outputDirectory}</classesDirectory>`. Without it, failsafe
    puts the module's artifact jar on the IT classpath. `spring-boot-maven-plugin` has repackaged
    that jar into the `BOOT-INF/classes` layout, so `KafkaPipelineApplication` and
    `application.yml` can't be found. `spring-boot-starter-parent` sets the same value for the same
    reason; this repo doesn't inherit from it.
- **Log levels in ITs**:
  - `io.payconductor`, `org.springframework.kafka` and `org.springframework.messaging` at TRACE
    (see R2's correction).
  - `org.apache.kafka` at DEBUG, as a requirement, not a convenience. At TRACE,
    `KafkaProducer.doSend` logs `ProducerRecord.toString()`, which prints header values as
    `Arrays.toString(bytes)`. The test's own producer would then print the header marker in the
    form R11 forbids, and the assertion would fail for the wrong reason. At DEBUG and below,
    payload values print as `[B@…`.
  - The spring-kafka adapter and error-handler paths are the ones in scope. kafka-clients TRACE is
    network-level output that operators don't enable in production.
- **Alternatives**:
  - `@EmbeddedKafka`: rejected, because the constitution requires Testcontainers.
  - Broker-free `MockConsumer` harness: rejected, because it's intricate and proves less than a
    real broker.

## R11. Proving "no payload, no key" in output (SC-001, FR-009)

- **Decision**:
  - Capture all console output with `OutputCaptureExtension`. Logback's `ConsoleAppender` writes
    through the live `System.out`.
  - **Corpus**: payloads are random alphanumerics plus the per-run marker. They contain no record
    key, topic name or log field name, so the window rule can't match logged metadata.
    Dead-letter headers (`kafka_dlt-exception-message`, `kafka_dlt-exception-stacktrace`) carry a
    separate header marker.
  - Assert that no line contains any of the following, each in raw and JSON-escaped form:
    - the payload marker or the header marker;
    - any 16-byte window of any payload, decoded as ISO-8859-1 so binary payloads can be searched;
    - for payloads of 16 bytes or more, the payload's hex form, base64 form, or the
      `Arrays.toString(bytes)` decimal form (the form kafka-clients' `RecordHeader.toString` uses);
    - the header values' `Arrays.toString` form.
  - Assert that no line contains the base64 key, any 8-character window of it, or the key's hex
    form.
  - Payload text is mostly alphanumeric, so JSON escaping can't hide a match.
- **Rationale**: JSON escaping changes `"`, `\` and control characters. Checking both forms closes
  that gap, and the windows catch a partial leak.

## R12. Runbook for verifying a logged digest (SC-005)

- **Decision**: `quickstart.md` documents the steps below. The commands are checked during
  implementation.
  1. Fetch the record at the logged coordinates with `kcat`.
  2. Compute `openssl dgst -sha256 -mac HMAC -macopt hexkey:<hex of decoded key>`.
  3. Compute the fingerprint as `base64 -d | shasum -a 256 | cut -c1-8`.
- **Rationale**: these are standard tools, and no service endpoint is needed.
