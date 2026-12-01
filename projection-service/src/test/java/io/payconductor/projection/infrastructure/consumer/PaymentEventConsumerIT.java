package io.payconductor.projection.infrastructure.consumer;

import static io.payconductor.projection.infrastructure.consumer.KafkaPostgresTestResource.PARTITIONS;
import static io.payconductor.projection.infrastructure.consumer.KafkaPostgresTestResource.TOPIC;
import static io.restassured.RestAssured.given;
import static java.nio.charset.StandardCharsets.ISO_8859_1;
import static java.nio.charset.StandardCharsets.US_ASCII;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.assertj.core.api.SoftAssertions.assertSoftly;
import static org.awaitility.Awaitility.await;
import static org.hamcrest.Matchers.hasItem;

import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.QuarkusTestProfile;
import io.quarkus.test.junit.TestProfile;
import java.io.ByteArrayOutputStream;
import java.security.SecureRandom;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.assertj.core.api.SoftAssertions;
import org.eclipse.microprofile.config.ConfigProvider;
import org.jboss.logging.Logger;
import org.jboss.logmanager.Level;
import org.junit.jupiter.api.Test;

/**
 * The projection consumer against a real broker, with {@code io.payconductor} at TRACE and the
 * frameworks at the service's INFO. Each consumed record must produce one DEBUG line with its
 * coordinates and payload size, and no log output may carry any part of a record's value, key or
 * headers (US1; FR-001 to FR-005; SC-001, SC-002; contracts/consumed-record-log-line.md).
 * Consumption must stay as it was: every record acknowledged and its offset committed, empty,
 * non-UTF-8 and no-value records included, the channel live, and no line written while DEBUG is
 * off (US2; FR-006, FR-007; SC-003).
 *
 * <p>The methods share one boot, and with it the topic, the consumer group and the root logger. So
 * that they don't depend on their order, every method opens its own {@link LogCapture} before
 * producing, returns only after the group's commits reach the end offsets, and restores in
 * {@code finally} any log level it changed.
 *
 * <p>Records go through a raw {@code KafkaProducer<String, byte[]>}, so the broker stores exactly
 * the bytes a test chose, non-UTF-8, empty and null values included. Each batch goes round-robin
 * over the partitions, record {@code i} to partition {@code i % 3}, so a method's first batch
 * reaches all three. The only header is {@value #TEST_MARKER_HEADER}. Never add a
 * {@code content-type} or {@code ce_*} header: the connector would parse the record as a
 * CloudEvent, and a parse failure stops the channel for the rest of the class (research.md R7).
 * {@code traceparent}, {@code tracestate} and {@code baggage} stay out too, because they are
 * tracing input.
 */
@QuarkusTest
@TestProfile(PaymentEventConsumerIT.Profile.class)
class PaymentEventConsumerIT {

    private static final String GROUP = "projection-service";

    /** The log category application.properties sets to DEBUG, and the profile to TRACE. */
    private static final String PAYCONDUCTOR_CATEGORY = "io.payconductor";

    /** The consumer's logger, as contracts/consumed-record-log-line.md names it. */
    private static final String CONSUMER_LOGGER =
            "io.payconductor.projection.infrastructure.consumer.PaymentEventConsumer";

    /** The prefix of SmallRye Reactive Messaging's loggers: its provider and Kafka connector. */
    private static final String MESSAGING_LOGGERS = "io.smallrye.reactive.messaging";

    /** The whole text of a consumer line, as contracts/consumed-record-log-line.md defines it. */
    private static final Pattern CONSUMER_LINE = Pattern.compile(
            "^Received payment event: topic=payment\\.events partition=(\\d+) offset=(\\d+)"
                    + " payload_size=(\\d+|<null>)$");

    private static final String TEST_MARKER_HEADER = "x-payconductor-test-marker";

    private static final Duration COMMIT_TIMEOUT = Duration.ofSeconds(90);

    private static final int PAYMENT_FAILED_BYTES = 8 * 1024;

    /**
     * Characters that take 2 bytes in UTF-8 (e acute, u umlaut, n tilde) or 3 bytes (euro sign, two
     * CJK ideographs, check mark).
     */
    private static final String MULTI_BYTE = "éüñ€日本✓";

    private static final String ALPHANUMERICS =
            "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789";
    private static final SecureRandom RANDOM = new SecureRandom();

    /**
     * Raises {@code io.payconductor} to TRACE, so the capture holds the consumer's output at every
     * level. Min-level is fixed at build time, which is why this takes a profile. The root logger
     * keeps the service's INFO. The HTTP test port is random, because compose's schema-registry may
     * hold 8081, and Dev Services stays off because the IT owns its containers.
     */
    public static class Profile implements QuarkusTestProfile {

        @Override
        public Map<String, String> getConfigOverrides() {
            return Map.of(
                    "quarkus.log.category.\"io.payconductor\".level", "TRACE",
                    "quarkus.log.category.\"io.payconductor\".min-level", "TRACE",
                    "quarkus.http.test-port", "0",
                    "quarkus.devservices.enabled", "false");
        }

        @Override
        public List<TestResourceEntry> testResources() {
            return List.of(new TestResourceEntry(KafkaPostgresTestResource.class));
        }
    }

    @Test
    void should_log_one_payload_free_coordinates_line_per_record_when_consuming_the_corpus()
            throws Exception {
        assertTraceEnabledForTheConsumer();
        String idempotencyKeyMarker = randomAlphanumeric(24);
        String failureTextMarker = randomAlphanumeric(24);
        String nonUtf8Marker = randomAlphanumeric(24);
        String headerMarker = randomAlphanumeric(24);
        List<Sent> corpus = List.of(
                Sent.keyed("PaymentInitiated JSON", paymentInitiated(idempotencyKeyMarker)),
                Sent.keyed("8 KiB PaymentFailed JSON", paymentFailed(failureTextMarker)),
                Sent.keyed("non-UTF-8 value", nonUtf8(nonUtf8Marker)),
                Sent.keyed("empty value", new byte[0]),
                Sent.keyed("tombstone", null));

        List<Produced> produced;
        Transcript transcript;
        try (LogCapture capture = LogCapture.start()) {
            produced = produce(corpus, headerMarker);
            awaitCommitsAtEndOffsets();
            transcript = Transcript.of(capture.entries());
        }

        ForbiddenText forbidden = recordContent(corpus, headerMarker)
                .marker("idempotency-key marker", idempotencyKeyMarker)
                .marker("failure-text marker", failureTextMarker)
                .marker("non-UTF-8 value marker", nonUtf8Marker);
        assertSoftly(softly -> {
            softly.check(() -> forbidden.assertAbsentFrom(transcript.text()));
            checkConsumerLines(softly, transcript, produced);
        });
    }

    @Test
    void should_commit_every_partition_to_its_end_and_stay_live_when_consuming_edge_records()
            throws Exception {
        assertTraceEnabledForTheConsumer();
        String headerMarker = randomAlphanumeric(24);
        List<String> nonUtf8Markers =
                List.of(randomAlphanumeric(24), randomAlphanumeric(24), randomAlphanumeric(24));
        // Record i goes to partition i % 3, so every partition gets one record of each kind, and
        // each kind is first on one partition, second on another and last on the third.
        List<Sent> edgeRecords = List.of(
                Sent.keyed("empty value", new byte[0]),
                Sent.keyed("non-UTF-8 value", nonUtf8(nonUtf8Markers.get(0))),
                Sent.keyed("tombstone", null),
                Sent.keyed("non-UTF-8 value", nonUtf8(nonUtf8Markers.get(1))),
                Sent.keyed("tombstone", null),
                Sent.keyed("empty value", new byte[0]),
                Sent.keyed("tombstone", null),
                Sent.keyed("empty value", new byte[0]),
                Sent.keyed("non-UTF-8 value", nonUtf8(nonUtf8Markers.get(2))));

        List<Produced> produced;
        Throwable commitsShortOfEnd;
        Transcript transcript;
        try (LogCapture capture = LogCapture.start()) {
            produced = produce(edgeRecords, headerMarker);
            // Kept rather than thrown, so that a channel that stalls still reports its liveness,
            // the framework's warnings and its lines below.
            commitsShortOfEnd = catchThrowable(PaymentEventConsumerIT::awaitCommitsAtEndOffsets);
            transcript = Transcript.of(capture.entries());
        }

        ForbiddenText forbidden = recordContent(edgeRecords, headerMarker);
        nonUtf8Markers.forEach(marker -> forbidden.marker("non-UTF-8 value marker", marker));
        assertSoftly(softly -> {
            softly.assertThat(commitsShortOfEnd)
                    .as("failure waiting for the committed offsets to reach the end offsets")
                    .isNull();
            softly.check(PaymentEventConsumerIT::assertPaymentEventsLive);
            checkConsumerLines(softly, transcript, produced);
            softly.assertThat(messagingWarnings(transcript))
                    .as("capture entries from %s* at WARNING or above", MESSAGING_LOGGERS)
                    .isEmpty();
            softly.check(() -> forbidden.assertAbsentFrom(transcript.text()));
        });
    }

    @Test
    void should_write_no_consumer_line_and_still_commit_when_debug_is_off() throws Exception {
        String headerMarker = randomAlphanumeric(24);
        String idempotencyKeyMarker = randomAlphanumeric(24);
        String failureTextMarker = randomAlphanumeric(24);
        String nonUtf8Marker = randomAlphanumeric(24);
        String controlMarker = randomAlphanumeric(24);
        Sent initiated =
                Sent.keyed("PaymentInitiated JSON", paymentInitiated(idempotencyKeyMarker));
        Sent failed = Sent.keyed("8 KiB PaymentFailed JSON", paymentFailed(failureTextMarker));
        Sent nonUtf8Value = Sent.keyed("non-UTF-8 value", nonUtf8(nonUtf8Marker));
        Sent control = Sent.keyed(
                "positive-control PaymentInitiated JSON", paymentInitiated(controlMarker));

        java.util.logging.Logger payconductorCategory =
                java.util.logging.Logger.getLogger(PAYCONDUCTOR_CATEGORY);
        Transcript debugOff;
        List<Produced> controlProduced;
        Transcript transcript;
        try (LogCapture capture = LogCapture.start()) {
            java.util.logging.Level previousLevel = payconductorCategory.getLevel();
            payconductorCategory.setLevel(Level.INFO);
            try {
                assertThat(Logger.getLogger(CONSUMER_LOGGER).isDebugEnabled())
                        .as("DEBUG enabled for the consumer's logger with %s at INFO",
                                PAYCONDUCTOR_CATEGORY)
                        .isFalse();
                produce(List.of(initiated, failed, nonUtf8Value), headerMarker);
                awaitCommitsAtEndOffsets();
                debugOff = Transcript.of(capture.entries());
            } finally {
                payconductorCategory.setLevel(previousLevel);
            }
            // Positive control: with the level restored, the same capture must get the one line
            // for a record sent to partition 0.
            controlProduced = produce(List.of(control), headerMarker);
            awaitCommitsAtEndOffsets();
            transcript = Transcript.of(capture.entries());
        }

        ForbiddenText forbidden =
                recordContent(List.of(initiated, failed, nonUtf8Value, control), headerMarker)
                        .marker("idempotency-key marker", idempotencyKeyMarker)
                        .marker("failure-text marker", failureTextMarker)
                        .marker("non-UTF-8 value marker", nonUtf8Marker)
                        .marker("positive-control idempotency-key marker", controlMarker);
        assertSoftly(softly -> {
            softly.assertThat(consumerEntryLines(debugOff))
                    .as("capture lines of consumer entries while %s was at INFO",
                            PAYCONDUCTOR_CATEGORY)
                    .isEmpty();
            softly.check(() -> forbidden.assertAbsentFrom(transcript.text()));
            checkConsumerLines(softly, transcript, controlProduced);
        });
    }

    /**
     * Fails unless the consumer's logger has TRACE enabled, so that a capture holds everything the
     * consumer can write and a leak check over it covers every level.
     */
    private static void assertTraceEnabledForTheConsumer() {
        assertThat(Logger.getLogger(CONSUMER_LOGGER).isTraceEnabled())
                .as("TRACE enabled for the consumer's logger, so the capture holds every level it"
                        + " can write at")
                .isTrue();
    }

    /**
     * Fails unless {@code GET /q/health/live} answers 200 with the {@code payment-events} channel
     * reported {@code [OK]}. A channel that has failed, for example on a nacked record under the
     * connector's default fail-stop strategy, is reported {@code [KO]}, and the endpoint answers
     * 503.
     */
    private static void assertPaymentEventsLive() {
        given().when().get("/q/health/live")
                .then()
                .statusCode(200)
                .body("checks.data.'payment-events'", hasItem("[OK]"));
    }

    /** The capture lines of the consumer's entries, at any level. */
    private static List<Integer> consumerEntryLines(Transcript transcript) {
        return transcript.entries().stream()
                .filter(numbered -> CONSUMER_LOGGER.equals(numbered.entry().loggerName()))
                .map(Transcript.Numbered::line)
                .toList();
    }

    /**
     * SmallRye Reactive Messaging's entries at WARNING or above, such as a method that threw
     * (SRMSG00200, SRMSG00201), a nack under fail-stop (SRMSG18203), a source failure (SRMSG18228)
     * or a FATAL (SRMSG18241). Levels are compared by value, because JBoss names them WARN, ERROR
     * and FATAL, and JUL names them WARNING and SEVERE. Each entry is named by its capture line,
     * level and logger, never by its text.
     */
    private static List<String> messagingWarnings(Transcript transcript) {
        List<String> warnings = new ArrayList<>();
        for (Transcript.Numbered numbered : transcript.entries()) {
            LogCapture.Entry entry = numbered.entry();
            if (entry.loggerName() != null
                    && entry.loggerName().startsWith(MESSAGING_LOGGERS)
                    && entry.level().intValue() >= java.util.logging.Level.WARNING.intValue()) {
                warnings.add("line " + numbered.line() + ": " + entry.level().getName()
                        + " [" + entry.loggerName() + "]");
            }
        }
        return warnings;
    }

    /**
     * The line checks for the records {@code produced} sent: every consumer entry is at DEBUG and
     * is exactly a contract line; the lines' (partition, offset) pairs are the produced ones, each
     * once; and each record's line gives its value's byte length, or {@code <null>} when it has no
     * value. Failures name capture lines, coordinates and record labels, never captured text.
     */
    private static void checkConsumerLines(
            SoftAssertions softly, Transcript transcript, List<Produced> produced) {
        List<Integer> notAtDebug = new ArrayList<>();
        List<Integer> notContractLines = new ArrayList<>();
        List<ConsumerLine> lines = new ArrayList<>();
        for (Transcript.Numbered numbered : transcript.entries()) {
            LogCapture.Entry entry = numbered.entry();
            if (!CONSUMER_LOGGER.equals(entry.loggerName())) {
                continue;
            }
            // By value: JBoss names this severity DEBUG, and JUL names the same value FINE.
            if (entry.level().intValue() != Level.DEBUG.intValue()) {
                notAtDebug.add(numbered.line());
            }
            Matcher matcher = CONSUMER_LINE.matcher(entry.text());
            if (matcher.matches()) {
                Coordinates coordinates = new Coordinates(
                        Integer.parseInt(matcher.group(1)), Long.parseLong(matcher.group(2)));
                lines.add(new ConsumerLine(coordinates, matcher.group(3)));
            } else {
                notContractLines.add(numbered.line());
            }
        }
        softly.assertThat(notAtDebug)
                .as("capture lines of consumer entries not at DEBUG")
                .isEmpty();
        softly.assertThat(notContractLines)
                .as("capture lines of consumer entries that are not a contract line")
                .isEmpty();
        softly.assertThat(lines)
                .extracting(ConsumerLine::coordinates)
                .as("(partition, offset) of the consumer lines")
                .containsExactlyInAnyOrderElementsOf(
                        produced.stream().map(Produced::coordinates).toList());
        for (Produced record : produced) {
            softly.assertThat(lines)
                    .filteredOn(line -> line.coordinates().equals(record.coordinates()))
                    .extracting(ConsumerLine::payloadSize)
                    .as("payload_size logged for the %s at %s",
                            record.sent().label(), record.coordinates())
                    .containsExactly(record.sent().expectedPayloadSize());
        }
    }

    /**
     * Sends {@code corpus} in order, record {@code i} to partition {@code i % 3}, each with the
     * test-marker header carrying {@code headerMarker}, and waits for each acknowledgement.
     *
     * @return each record with where the broker stored it, in corpus order
     */
    private static List<Produced> produce(List<Sent> corpus, String headerMarker)
            throws Exception {
        Map<String, Object> config = Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers(),
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class,
                ProducerConfig.ACKS_CONFIG, "all");
        List<Header> headers =
                List.of(new RecordHeader(TEST_MARKER_HEADER, headerMarker.getBytes(UTF_8)));
        List<Produced> produced = new ArrayList<>(corpus.size());
        try (KafkaProducer<String, byte[]> producer = new KafkaProducer<>(config)) {
            for (int i = 0; i < corpus.size(); i++) {
                Sent sent = corpus.get(i);
                ProducerRecord<String, byte[]> record = new ProducerRecord<>(
                        TOPIC, i % PARTITIONS, sent.key(), sent.value(), headers);
                RecordMetadata stored = producer.send(record).get(30, SECONDS);
                produced.add(new Produced(
                        sent, new Coordinates(stored.partition(), stored.offset())));
            }
        }
        return produced;
    }

    /**
     * Waits until the group's committed offset on every partition equals the partition's end
     * offset. The throttled commit strategy commits only partitions that have delivered a record,
     * so a partition with no committed offset counts as 0.
     */
    private static void awaitCommitsAtEndOffsets() {
        try (Admin admin = Admin.create(
                Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers()))) {
            await().atMost(COMMIT_TIMEOUT)
                    .pollInterval(Duration.ofMillis(250))
                    .untilAsserted(() -> assertThat(committedOffsets(admin))
                            .as("committed offsets of group %s by partition of %s", GROUP, TOPIC)
                            .isEqualTo(endOffsets(admin)));
        }
    }

    private static Map<Integer, Long> endOffsets(Admin admin) throws Exception {
        Map<TopicPartition, OffsetSpec> latest = new HashMap<>();
        for (int partition = 0; partition < PARTITIONS; partition++) {
            latest.put(new TopicPartition(TOPIC, partition), OffsetSpec.latest());
        }
        Map<Integer, Long> ends = new TreeMap<>();
        admin.listOffsets(latest).all().get(10, SECONDS)
                .forEach((partition, info) -> ends.put(partition.partition(), info.offset()));
        return ends;
    }

    private static Map<Integer, Long> committedOffsets(Admin admin) throws Exception {
        Map<TopicPartition, OffsetAndMetadata> committed = admin.listConsumerGroupOffsets(GROUP)
                .partitionsToOffsetAndMetadata()
                .get(10, SECONDS);
        Map<Integer, Long> offsets = new TreeMap<>();
        for (int partition = 0; partition < PARTITIONS; partition++) {
            OffsetAndMetadata offset = committed.get(new TopicPartition(TOPIC, partition));
            offsets.put(partition, offset == null ? 0L : offset.offset());
        }
        return offsets;
    }

    /** The broker the application consumes from, read from the application's configuration. */
    private static String bootstrapServers() {
        return ConfigProvider.getConfig().getValue("kafka.bootstrap.servers", String.class);
    }

    /** The keys, value forms and header marker of {@code corpus}, none of which may be logged. */
    private static ForbiddenText recordContent(List<Sent> corpus, String headerMarker) {
        ForbiddenText forbidden = new ForbiddenText().marker("header marker", headerMarker);
        for (Sent sent : corpus) {
            forbidden.marker("key of the " + sent.label(), sent.key());
            if (sent.value() != null) {
                forbidden.payload(sent.label(), sent.value());
            }
        }
        return forbidden;
    }

    /**
     * A PaymentInitiated event in payment-service's field names, whose idempotency key is the
     * marker.
     */
    private static byte[] paymentInitiated(String idempotencyKey) {
        return utf8("{\"eventId\":\"" + UUID.randomUUID()
                + "\",\"aggregateId\":\"" + UUID.randomUUID()
                + "\",\"merchantId\":\"" + randomAlphanumeric(12)
                + "\",\"amount\":{\"amountMinorUnit\":" + (1 + RANDOM.nextInt(1_000_000))
                + ",\"currency\":\"EUR\"},\"idempotencyKey\":\"" + idempotencyKey
                + "\",\"occurredAt\":\"" + randomInstant()
                + "\",\"aggregateVersion\":1}");
    }

    /**
     * A PaymentFailed event of exactly 8 KiB. Its failure text mixes random alphanumerics with 2-
     * and 3-byte characters, so the value has fewer characters than bytes, and holds the marker in
     * the middle.
     */
    private static byte[] paymentFailed(String failureTextMarker) {
        String head = "{\"eventId\":\"" + UUID.randomUUID()
                + "\",\"aggregateId\":\"" + UUID.randomUUID()
                + "\",\"failureReason\":\"";
        String tail = "\",\"processorResponseCode\":\"" + randomAlphanumeric(2)
                + "\",\"occurredAt\":\"" + randomInstant()
                + "\",\"aggregateVersion\":2}";
        String failureText = multiByteText() + " " + failureTextMarker + " " + multiByteText();
        int padding = PAYMENT_FAILED_BYTES - utf8(head + failureText + tail).length;
        return utf8(head + failureText + randomAlphanumeric(padding) + tail);
    }

    /**
     * At most 3,360 bytes of text: 280 words of 9 random alphanumerics, each ending in a
     * multi-byte character.
     */
    private static String multiByteText() {
        StringBuilder text = new StringBuilder();
        for (int i = 0; i < 280; i++) {
            text.append(randomAlphanumeric(9))
                    .append(MULTI_BYTE.charAt(i % MULTI_BYTE.length()));
        }
        return text.toString();
    }

    /**
     * Bytes no UTF-8 decoder round-trips (C3 followed by a non-continuation byte, then FF, FE and
     * two lone continuation bytes), followed by the marker, which makes the value long enough for
     * 16-character windows.
     */
    private static byte[] nonUtf8(String marker) {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        bytes.writeBytes(new byte[] {
            (byte) 0xC3, (byte) 0x28, (byte) 0xFF, (byte) 0xFE, (byte) 0x80, (byte) 0xBF});
        bytes.writeBytes(marker.getBytes(US_ASCII));
        return bytes.toByteArray();
    }

    /** A random ISO-8601 instant in 2024, so no window of it can match a time this run logs. */
    private static String randomInstant() {
        return Instant.parse("2024-01-01T00:00:00Z")
                .plusSeconds(RANDOM.nextInt(366 * 24 * 60 * 60))
                .plusNanos(RANDOM.nextInt(1_000_000_000))
                .toString();
    }

    private static byte[] utf8(String text) {
        return text.getBytes(UTF_8);
    }

    private static String randomAlphanumeric(int length) {
        StringBuilder text = new StringBuilder(length);
        for (int i = 0; i < length; i++) {
            text.append(ALPHANUMERICS.charAt(RANDOM.nextInt(ALPHANUMERICS.length())));
        }
        return text.toString();
    }

    /**
     * One corpus record.
     *
     * @param label names the record in failure reports without quoting it
     * @param key the record key, a random UUID
     * @param value the value bytes, or null for a record with no value
     */
    private record Sent(String label, String key, byte[] value) {

        static Sent keyed(String label, byte[] value) {
            return new Sent(label, UUID.randomUUID().toString(), value);
        }

        /** The contract's size for this record: the value's byte length, or {@code <null>}. */
        String expectedPayloadSize() {
            return value == null ? "<null>" : Integer.toString(value.length);
        }
    }

    /** A partition and an offset of {@code payment.events}. */
    private record Coordinates(int partition, long offset) {

        @Override
        public String toString() {
            return "partition " + partition + " offset " + offset;
        }
    }

    /** A sent record and where the broker stored it. */
    private record Produced(Sent sent, Coordinates coordinates) {}

    /** A consumer entry that is exactly a contract line, parsed. */
    private record ConsumerLine(Coordinates coordinates, String payloadSize) {}

    /**
     * The capture as one text for the leak search, each entry on its own line as
     * {@code <level> [<logger>] <text>}; a multi-line text, such as a stack trace, spans several
     * lines. Each entry keeps the 1-based number of its first line, so a failure can point at an
     * entry without quoting it.
     */
    private record Transcript(String text, List<Numbered> entries) {

        /** A captured entry and the transcript line it starts on. */
        record Numbered(int line, LogCapture.Entry entry) {}

        static Transcript of(List<LogCapture.Entry> captured) {
            StringBuilder text = new StringBuilder();
            List<Numbered> entries = new ArrayList<>(captured.size());
            int line = 1;
            for (LogCapture.Entry entry : captured) {
                String rendered = entry.level().getName() + " [" + entry.loggerName() + "] "
                        + entry.text();
                entries.add(new Numbered(line, entry));
                text.append(rendered).append('\n');
                line += 1 + (int) rendered.chars().filter(ch -> ch == '\n').count();
            }
            return new Transcript(text.toString(), List.copyOf(entries));
        }
    }

    /**
     * Text that must never appear in the capture. Each entry carries a label that names what leaked
     * without quoting it, so a failure report doesn't spread the content further.
     *
     * <p>Ported from kafka-pipeline's {@code AbstractKafkaPipelineIT} without its digest-key forms,
     * and with each value's 16-character windows also taken from its UTF-8 decoding: that is the
     * text the consumer holds as {@code eventJson}. Every form is checked raw and JSON-escaped, as
     * there: a JSON log format escapes {@code "}, {@code \}, {@code /} and control characters,
     * which would otherwise hide a match.
     */
    static final class ForbiddenText {

        /** Window length for partial-value leaks (SC-001). */
        private static final int PAYLOAD_WINDOW = 16;

        /** Needles up to this length are matched in one pass per length; longer ones with indexOf. */
        private static final int SLIDING_LIMIT = 64;

        private final Map<String, String> labelByNeedle = new LinkedHashMap<>();

        /** A marker string: raw, JSON-escaped, and its UTF-8 bytes in {@code Arrays.toString} form. */
        ForbiddenText marker(String label, String marker) {
            addRawAndJson(label, marker);
            add(label + " as Arrays.toString", decimal(marker.getBytes(UTF_8)));
            return this;
        }

        /**
         * A record value: every 16-character window of it decoded as UTF-8, and decoded as
         * ISO-8859-1 (one character per byte, so binary values can be searched); and for values of
         * 16 bytes or more, the whole value as hex, upper-case hex, base64 and
         * {@code Arrays.toString}.
         */
        ForbiddenText payload(String label, byte[] value) {
            addWindows(label + " 16-character UTF-8 window", new String(value, UTF_8));
            addWindows(label + " 16-character ISO-8859-1 window", new String(value, ISO_8859_1));
            if (value.length >= PAYLOAD_WINDOW) {
                String hex = HexFormat.of().formatHex(value);
                add(label + " as hex", hex);
                add(label + " as upper-case hex", hex.toUpperCase(Locale.ROOT));
                addRawAndJson(label + " as base64", Base64.getEncoder().encodeToString(value));
                add(label + " as Arrays.toString", decimal(value));
            }
            return this;
        }

        /** Fails listing every kind of forbidden text found, with its hit count and first line. */
        void assertAbsentFrom(String output) {
            Map<String, Hits> hits = new LinkedHashMap<>();
            Map<Integer, Map<String, String>> shortNeedles = new HashMap<>();
            labelByNeedle.forEach((needle, label) -> {
                if (needle.length() <= SLIDING_LIMIT) {
                    shortNeedles.computeIfAbsent(needle.length(), length -> new HashMap<>())
                            .put(needle, label);
                } else {
                    int at = output.indexOf(needle);
                    if (at >= 0) {
                        hits.computeIfAbsent(label, any -> new Hits(lineNumber(output, at))).count++;
                    }
                }
            });
            shortNeedles.forEach((length, needles) -> {
                for (int i = 0; i + length <= output.length(); i++) {
                    String label = needles.get(output.substring(i, i + length));
                    if (label != null) {
                        int at = i;
                        hits.computeIfAbsent(label, any -> new Hits(lineNumber(output, at))).count++;
                    }
                }
            });
            assertThat(hits)
                    .as("record value, key, header or marker text in the captured log output"
                            + " (label=hits and first line)")
                    .isEmpty();
        }

        private void addWindows(String label, String text) {
            for (int i = 0; i + PAYLOAD_WINDOW <= text.length(); i++) {
                addRawAndJson(label, text.substring(i, i + PAYLOAD_WINDOW));
            }
        }

        private void addRawAndJson(String label, String text) {
            add(label, text);
            add(label + " (JSON-escaped)", jsonEscaped(text));
        }

        private void add(String label, String needle) {
            labelByNeedle.putIfAbsent(needle, label);
        }

        /**
         * {@code Arrays.toString(bytes)} without its brackets, so a value embedded in a longer
         * rendered array, as a header value is, still matches.
         */
        private static String decimal(byte[] bytes) {
            String rendered = Arrays.toString(bytes);
            return rendered.substring(1, rendered.length() - 1);
        }

        /**
         * {@code text} as a JSON string body: {@code "}, {@code \} and {@code /} are
         * backslash-escaped, and so are other ISO controls.
         */
        private static String jsonEscaped(String text) {
            StringBuilder out = new StringBuilder(text.length());
            for (int i = 0; i < text.length(); i++) {
                char ch = text.charAt(i);
                switch (ch) {
                    case '"' -> out.append("\\\"");
                    case '\\' -> out.append("\\\\");
                    case '/' -> out.append("\\/");
                    case '\b' -> out.append("\\b");
                    case '\f' -> out.append("\\f");
                    case '\n' -> out.append("\\n");
                    case '\r' -> out.append("\\r");
                    case '\t' -> out.append("\\t");
                    default -> {
                        if (Character.isISOControl(ch)) {
                            out.append(String.format("\\u%04X", (int) ch));
                        } else {
                            out.append(ch);
                        }
                    }
                }
            }
            return out.toString();
        }

        private static int lineNumber(String output, int index) {
            int line = 1;
            for (int i = 0; i < index; i++) {
                if (output.charAt(i) == '\n') {
                    line++;
                }
            }
            return line;
        }

        private static final class Hits {

            private final int firstLine;
            private int count;

            private Hits(int firstLine) {
                this.firstLine = firstLine;
            }

            @Override
            public String toString() {
                return count + " hit(s), first at line " + firstLine;
            }
        }
    }
}
