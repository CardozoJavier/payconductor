# Research: Projection Consumer Payload-Safe Logging

Phase 0 decisions for [plan.md](plan.md). SmallRye citations are to SmallRye Reactive Messaging
4.25.0 sources (the version Quarkus 3.17.5 resolves here). The line numbers are from the
`smallrye-reactive-messaging-provider` and `smallrye-reactive-messaging-kafka` source jars.

Recalled decisions:
- **#720** (001-dlq-safe-logging, implemented): never log the payload; give the size in bytes as
  received; mark a no-value record `<null>`, distinct from an empty one. Put the line's rules in a
  JDK-only domain record so they can be unit-tested.
- **#732** (discovery, 2026-11-30): on Docker Engine 29, Testcontainers 1.20.4 needs a Docker API
  pin, and projection-service had none.

## R1. Spike: the chosen design works end to end

- **What was run** (2026-12-01): a throwaway copy of the parent pom and `projection-service`,
  outside the repository, with:
  - this plan's consumer signature and line;
  - the pom changes and `docker-java.properties`;
  - a one-method `@QuarkusTest` under failsafe, using the profile, test resource and JUL capture
    designed in R8 and R10.

  It ran with `mvn -o verify`. Two runs passed: 21.8 s and 17.4 s for the class, including a
  13.5 s boot.
- **What it showed**:
  - **Boot**: the module's first test boot succeeded on the classpath it ships with (R2).
    Hibernate ORM disables itself (no entities), and Flyway warns `No migrations found`.
  - **Metadata injection**: it passes Quarkus's build-time validation, and at runtime it supplies
    the record.
  - **Sizes**: five records over 3 partitions logged:
    - `payload_size=34` for JSON;
    - `0` for an empty value;
    - `6` for the 6-byte non-UTF-8 value `C3 28 FF FE 80 BF`;
    - `41` for 41 bytes of multi-byte text, which is fewer characters;
    - `<null>` for a tombstone. The method was invoked, and the record was committed.
  - **Commits and liveness**: committed offsets reached the end offset on all 3 partitions, and
    `GET /q/health/live` was UP with `"payment-events": "[OK]"`.
  - **Logging**:
    - `java.util.logging.LogManager` was `org.jboss.logmanager.LogManager`, and a handler on the
      JUL root logger received every consumer line.
    - Under the profile, the consumer's logger reported `isTraceEnabled() == true`.
    - Setting `io.payconductor` to INFO at runtime made `isDebugEnabled()` false, and restoring
      the level made it true again.
  - **Framework output while consuming**, at the service's levels:
    - `SRMSG18256: Initialize record store for topic-partition 'payment.events-N' at position -1.`
      (INFO);
    - the OpenTelemetry exporter's WARN `Failed to export TraceRequestMarshalers. ... Connection
      refused: localhost/127.0.0.1:4318`, when no collector runs.

    Neither carries record content.
- **Third run** (after plan review round 1). It added `@Acknowledgment(POST_PROCESSING)` and a
  temporary stdout probe of `eventJson`'s length. It ran for 35.1 s and showed:
  - **Unchanged**: boot, commits and liveness behaved as before.
  - **`eventJson` delivery**: the value arrived on every record, with lengths 34, 0, 32 (the 41-byte
    multi-byte value) and 6, and `null` for the tombstone.
  - **Config read**: `kafka.bootstrap.servers` read through `ConfigProvider` matched the
    container's address.
  - **DEBUG off**: with `io.payconductor` at INFO, 3 records were committed, and the capture held no
    consumer entry and no SmallRye WARN or ERROR.
  - **Positive control**: after the level was restored, one more record produced exactly one
    consumer line.
  - **Producer config dump**: `ProducerConfig values` never reached the capture. After boot,
    Quarkus's kafka-client extension registers log categories for `org.apache.kafka.clients`,
    `org.apache.kafka.common.utils` and `org.apache.kafka.common.metrics` (`KafkaProcessor`) that
    suppress their INFO output. Only the test resource's Admin client, which is created before
    boot, logged its config at INFO.
- **Decision**: proceed. `PaymentEventConsumerIT` repeats this proof in the repository.

## R2. BOM order: Spring Boot's versions win, and stay

- **Decision**: no dependency or BOM change.
- **Rationale**:
  - The parent's `dependencyManagement` imports `spring-boot-dependencies` 3.4.2 before
    `quarkus-bom` 3.17.5 (`pom.xml:48-75`), so 47 artifacts on projection-service's classpath
    resolve to Boot's versions. Some examples:

    | Artifact | Resolved (Boot) | quarkus-bom |
    |---|---|---|
    | kafka-clients | 3.8.1 | 3.7.1 |
    | hibernate-core | 6.6.5.Final | 6.6.3.Final |
    | OpenTelemetry | 1.43.0 | 1.42.1 |
    | jakarta.annotation-api | 2.1.1 | 3.0.0 |
    | Netty | 4.1.117 | 4.1.115 |
    | JUnit | 5.11.4 | 5.10.5 |
  - That is the production classpath today, and R1 booted and consumed on it.
  - Reordering would change runtime library versions, and with them consumption behaviour, which
    FR-006 forbids.
- **Follow-up** (outside this feature): give projection-service its own `quarkus-bom` import ahead
  of the Spring one, or stop sharing one `dependencyManagement` between the Spring and Quarkus
  modules.

## R3. Reading the coordinates without changing the ack: metadata injection

- **Decision**:
  `public void onPaymentEvent(String eventJson, IncomingKafkaRecordMetadata<String, String> metadata)`.
  - The metadata type is `io.smallrye.reactive.messaging.kafka.api.IncomingKafkaRecordMetadata`.
  - The method also carries `@Acknowledgment(Acknowledgment.Strategy.POST_PROCESSING)`, the
    strategy it already gets by default. SmallRye allows it for a PAYLOAD subscriber, and R1's third
    run booted and committed with it. It pins the ack, so a later signature change can't move it
    silently.
- **Rationale**:
  - **Consumption shape**: a void method's consumption shape comes from its first parameter. A
    first parameter that isn't a `Message` makes it PAYLOAD (`MediatorConfigurationSupport`,
    lines 198–216).
  - **Ack**: a PAYLOAD subscriber defaults to POST_PROCESSING (lines 588–594). The record is acked
    after the method returns, and nacked if it throws (`SubscriberMediator`, lines 184–202).
    Today's `onPaymentEvent(String)` has the same shape.
  - **Commit and failure handling**: both come from connector configuration
    (`KafkaSource`, lines 117–124), which this feature doesn't touch.
  - **Extra parameters**: they are filled from the message's metadata by exact class
    (`AbstractMediator`, lines 57–83: `msg.getMetadata().get(type).orElse(null)`).
  - **Payload parameter**: the parameter whose type equals the ingested payload type gets the
    payload (line 64). `eventJson` therefore keeps receiving the value only while that type is
    `String`. R1's third run printed its length on every record.
  - **Never null**: every Kafka record carries
    `io.smallrye.reactive.messaging.kafka.api.IncomingKafkaRecordMetadata` (`IncomingKafkaRecord`,
    lines 14 and 39), so the argument is never null on this channel.
    - If a connector upgrade ever attached a different class, the argument would be null. Every
      record would then throw under DEBUG, be nacked, and stop the channel.
    - `PaymentEventConsumerIT`, run by the build gate, is the guard.
    - A null branch would be dead code today, and PIT would report it as a surviving mutant.
  - **Spike**: R1 confirmed all of the above.
  - **Why `eventJson` stays**: the method doesn't read it, but it fixes the PAYLOAD shape and the
    ingested type, and Phase 1 routing will consume it.
- **Alternatives rejected**:
  - **A `Message<String>` parameter**: a void method taking a `Message` is rejected outright
    (`unsupportedSynchronousSignature`, lines 207–210). As `CompletionStage<Void>`, it would switch
    to MANUAL ack: a new ack path, against FR-006.
  - **A `ConsumerRecord<String, String>` payload**: it changes the ingested type and adds a
    converter hop. Its `toString()` also prints the value.
  - **An incoming interceptor**: it adds a second component, and the line would no longer come
    from the consumer.

## R4. Payload size: `ConsumerRecord.serializedValueSize()`

- **Decision**: the size is `metadata.getRecord().serializedValueSize()`. `ConsumerRecord.NULL_SIZE`
  (-1) means no value.
- **Rationale**:
  - **How kafka-clients 3.8.1 builds the record** (`CompletedFetch.parseRecord`, lines 310–336):
    1. It deserialises the value buffer (line 327).
    2. It then takes the size as `valueBytes.remaining()`, or `NULL_SIZE` for a null value
       (line 335).
  - **Why the size is still exact**: `remaining()` is only the fetched byte count if
    deserialisation leaves the buffer's position where it was. Here it does:
    1. SmallRye's `DeserializerWrapper` overrides only the `byte[]` methods. kafka-clients
       therefore calls the interface default `deserialize(topic, headers, ByteBuffer)`
       (`Deserializer.java:72-74`).
    2. That default copies the buffer with `Utils.toArray`, which reads from the backing array or
       restores the position (`Utils.java:290-301`).
    3. `StringDeserializer` only ever sees the copy.
  - **Result**: the size is the byte length as received (FR-003), with no re-encoding of the
    `String`, and -1 only for a null value. FR-006 keeps the deserialiser, and R1's sizes
    (34, 0, 6, 41) agree.
  - The IT corpus contains one record for each wrong way to compute the size:
    - **Multi-byte text**: bytes ≠ `String.length()`. R1 logged 41 for a value with fewer
      characters.
    - **Non-UTF-8 value**: bytes ≠ `getBytes(UTF_8).length`. The 6 raw bytes decode to 6
      characters, 5 of them U+FFFD, which re-encode to 16 bytes.
- **Alternatives rejected**:
  - `eventJson.getBytes(UTF_8).length` is wrong for non-UTF-8 values, and it reads the value.
  - `eventJson.length()` counts characters, not bytes.

## R5. Records with no value

- **Behaviour**: the connector doesn't filter tombstones. `StringDeserializer` returns null, and
  the method is invoked with `eventJson == null`. R1 observed both the `<null>` line and the
  commit.
- **Decision**:
  - the line says `payload_size=<null>`, and an empty value says `payload_size=0` (FR-004);
  - `<null>` is 001's marker (`DlqLogEvent.NULL_VALUE`), so one search covers both services.

## R6. Leak oracle and corpus

- **Decision**: port 001's `ForbiddenText` (`AbstractKafkaPipelineIT`), nested in
  `PaymentEventConsumerIT`, without the digest-key forms. Each form is checked raw and
  JSON-escaped, as in 001.
- **Needles**:
  - every marker (raw, and as its UTF-8 bytes in `Arrays.toString` form);
  - every record key;
  - the header marker (raw and in `Arrays.toString` form);
  - every 16-character window of each value, decoded as UTF-8 and as ISO-8859-1. UTF-8 is the text
    the consumer holds as `eventJson`; ISO-8859-1 covers any byte-level rendering.
  - for values of 16 bytes or more, the whole value as hex, upper-case hex, base64 and
    `Arrays.toString`.
- **Matching and failure reports**: needles up to 64 characters are matched in one pass per
  length. A failure names the needle's label, hit count and first line number, never the matched
  text.
- **False-match rules for the corpus**:
  - Values use payment-service's event field names, with random alphanumeric values.
  - No value contains log vocabulary: the topic name, the group id, logger names, the line's
    labels (`topic=`, `partition=`, `offset=`, `payload_size=`), level names or
    `Received payment event`.
  - Markers are random per run.
  - A value shorter than 16 bytes adds no windows. The non-UTF-8 value therefore carries a marker
    after its invalid bytes, and the empty value is checked only through its `payload_size=0`.
- **Capture scope**: from just before the corpus is produced until commits reach the end offsets.
  Boot output isn't consuming a record.

## R7. Framework output and FR-001's scope

- **Finding**: SmallRye's incoming-side Kafka messages name the channel, topic, partition, group or
  exception, never the record value.
  - The templates that print a `Message` are on the outgoing side (`KafkaLogging`, ids around
    lines 57–73), and this service has no outgoing channel.
  - kafka-clients logs no record values at INFO.
  - R1's capture agrees.
- **Carve-out** (pre-existing, unchanged by this feature; spec Clarifications, Session 2026-12-01):
  - **The input**: a record the connector treats as a CloudEvent
    (`KafkaCloudEventHelper.getCloudEventMode`, lines 441–449):
    - in structured mode, when `content-type` starts with `application/cloudevents`
      (`CE_CONTENT_TYPE_PREFIX`, line 41; for example `application/cloudevents+json`);
    - in binary mode, when all the mandatory `ce_*` headers are present.
  - **The failure**: the value or an attribute fails to parse.
    - In structured mode: the JSON itself, `source` or `dataschema` (`URI.create`), or `time`
      (`ZonedDateTime.parse`), at lines 95, 106 and 116.
    - In binary mode: the same attributes, read from the `ce_*` headers, at lines 161, 174 and 184.
  - **What happens**:
    - `KafkaSource` builds each `IncomingKafkaRecord` inside its stream mapper (lines 170–172), so
      the exception fails the stream itself.
    - The stream's failure callback reports it (lines 194–195). The channel stops whatever the
      failure strategy, because the strategy only handles nacked records.
    - SmallRye logs `SRMSG18228: A failure has been reported for Kafka topics` (`KafkaLogging`,
      lines 128–130) at WARN with the cause. The parse error's message can quote value or header
      text.
  - **Why it isn't closed here**: that needs `cloud-events=false` on the channel, which changes how
    such records are consumed. FR-006 and US2 AS3 forbid that change.
  - **Why it's not urgent**: payment-service sends neither kind of header.
  - **Follow-up**: decide on `cloud-events=false` for `payment-events`, together with the channel's
    failure strategy.
    - Availability is a further reason to decide. `getHeader` decodes a header with
      `new String(header.value(), UTF_8)` (line 462), so a null-valued `content-type` header, or a
      null-valued mandatory `ce_*` header that the check reaches, throws in the same stream mapper
      and stops the channel.
    - That case quotes no record text, so FR-001 isn't affected.
- **Other failure reports**: SmallRye's SRMSG00200 and SRMSG00201 (`ProviderLogging`, lines 24–30)
  and SRMSG18228 print an exception.
  - They stay payload-free only while no exception message carries record text.
  - This feature adds no failure path (FR-007).
  - Method 2 asserts that no `io.smallrye.reactive.messaging*` WARN or ERROR appears while the
    edge-case records are consumed.

## R8. Test configuration

- **Profile overrides** (only these):
  - `quarkus.log.category."io.payconductor".level=TRACE` and `.min-level=TRACE`.
    - Min-level is fixed at build time (default DEBUG). A `@TestProfile` re-augments the app, and
      R1 confirmed TRACE was enabled.
    - This proves the consumer's own output at every level (FR-001), while the framework stays at
      the service's root INFO.
  - `quarkus.http.test-port=0`. Quarkus's default test port is 8081, and README step 1 starts
    compose's schema-registry on 8081 (`docker-compose.yml:44`) before step 2 builds.
  - `quarkus.devservices.enabled=false`. The IT owns its containers. Dev Services would already
    stay off, because the bootstrap servers and datasource URL are set, but this stops a container
    start if an override is ever dropped.
- **Test-resource overrides** (only these): `kafka.bootstrap.servers`,
  `quarkus.datasource.jdbc.url`, `quarkus.datasource.username` and `quarkus.datasource.password`.
  They outrank `application.properties` and environment variables, so a developer's exported
  `KAFKA_BOOTSTRAP_SERVERS` or `DB_USERNAME` can't redirect the IT.
- **Postgres container**: `quarkus.flyway.migrate-at-start=true` connects at boot
  (`application.properties:11-12`). A real Postgres keeps the boot the same as production, as 001
  chose.
- **Topic**: `payment.events` is created with 3 partitions before boot. Otherwise broker
  auto-creation makes one partition, and US2 AS1 couldn't span partitions.
- **OpenTelemetry** stays as configured. With no collector it logs a connection WARN (R1); with
  compose's Jaeger running, spans go there. Neither affects the assertions.
- **`docker-java.properties`** (`api.version=1.44`): without it, Testcontainers 1.20.4 falls back
  to Docker API 1.32, which Docker Engine 29 rejects (#732). The file is copied from kafka-pipeline
  with its comment.

## R9. Native image

- **Decision**: not exercised by this feature.
- **Rationale**:
  - Quarkus wires the injected parameter through invokers it generates at build time; the change
    adds no reflection.
  - The native build is a separate profile (`-Pnative`), and nothing here changes its
    configuration.
- **Residual**: the native image is unverified with the new signature until the next native build
  runs.
- **That build may fail today for an unrelated reason**: `application.properties:29` passes
  `-J-Xmx64m` to `native-image`, which caps the builder JVM, not the service, at 64 MB.
- **Follow-up** (outside this feature, because it changes the service's configuration): verify the
  native build, and if it fails, move the memory limit to the runtime.

## R10. Test harness: `@QuarkusTest` under failsafe

- **Decision**: the Quarkus test is named `*IT`, as kafka-pipeline's are, so `mvn test` stays
  Docker-free. Failsafe is bound in the module with three settings:
  - **`classesDirectory` = `${project.build.outputDirectory}`**: otherwise failsafe puts the thin
    module jar on the classpath instead of `target/classes`. That is the same fix 001 made in
    kafka-pipeline (`kafka-pipeline/pom.xml:93-101`).
  - **`java.util.logging.manager=org.jboss.logmanager.LogManager`**: it makes JBoss LogManager the
    JVM's JUL manager. Quarkus's category levels then apply in the test JVM, and `LogCapture`
    hooks Quarkus's own root logger. This is the standard Quarkus test setting.
  - **`maven.home=${maven.home}`**: it lets Quarkus's test bootstrap resolve with the build's own
    settings.
- **Effect on the build**: the module sets no default `skipITs`, so `mvn clean install` runs the
  IT. The `native` profile's `skipITs=false` leaves it on.
- **Alternatives rejected**:
  - **`@QuarkusIntegrationTest`** (design B): it runs the packaged artifact at production log
    levels only, and depends on launcher conventions not verified for 3.17.5.
  - **A surefire-run `*Test`**: it would make `mvn test` need Docker, unlike kafka-pipeline.

## R11. Line format

- **Decision**:
  `Received payment event: topic=<topic> partition=<n> offset=<n> payload_size=<bytes>|<null>`.
- **Rationale**:
  - The old prefix stays, so existing searches still match.
  - The field names are 001's suffixes (`topic`, `partition`, `offset`, `payload_size`) without
    the `dlq_` prefix, because this line is plain text.
  - It is logged with `log.debug(Object)` and no format arguments, so nothing in the line is read
    as a format string.
  - Kafka topic names are limited to `[a-zA-Z0-9._-]`, and the other fields are numbers or the
    fixed marker, so the line can't be split or forged.
- **Alternative rejected**: an inline `debugf` with `%s` placeholders (design A) renders the same
  text, but leaves the format outside the unit-testable record.

## R12. Mutation-testing expectation

- **The record**: PIT runs surefire's unit tests, which kill the record's mutants.
- **The consumer**:
  - Mutants on its changed lines are killed only by `PaymentEventConsumerIT`, which PIT doesn't
    run. They will be triaged with that reason, as 001 triaged its infrastructure classes.
  - Replacing the `isDebugEnabled()` guard with `true` is an equivalent mutant: JBoss Logging's
    `debug` checks the level again, so nothing is written either way.

## R13. The runtime classpath is unchanged

- **Check**: `mvn dependency:list` on projection-service, before and after adding the four
  test-scope dependencies, keeping only compile- and runtime-scope entries.
- **Result**: the same 238 artifacts at the same versions. The test dependencies shift no runtime
  version through Maven's version mediation, so the packaged service
  (`target/quarkus-app/lib/main`) is unchanged.
- **Decision**: record the result, and repeat the check in the final verification (quickstart.md).
