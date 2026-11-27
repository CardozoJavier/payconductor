package io.payconductor.pipeline.infrastructure.dlq;

import static java.nio.charset.StandardCharsets.ISO_8859_1;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.jayway.jsonpath.InvalidJsonException;
import com.jayway.jsonpath.JsonPath;
import io.payconductor.pipeline.KafkaPipelineApplication;
import java.math.BigInteger;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ExecutionException;
import java.util.function.Predicate;
import java.util.regex.Pattern;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.awaitility.core.ConditionTimeoutException;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.kafka.ConfluentKafkaContainer;
import org.testcontainers.lifecycle.Startables;
import org.testcontainers.utility.DockerImageName;

/**
 * Runs the real kafka-pipeline application against a Kafka broker and a Postgres, and provides
 * the producer, committed-offset and captured-output helpers the DLQ consumer ITs share.
 *
 * <p>The containers follow the singleton pattern: started once per JVM in the static initializer,
 * with no {@code @Testcontainers} or {@code @Container}, and removed by Ryuk at JVM exit. The
 * extension's per-class stop could take the broker down before {@link DirtiesContext} closes the
 * context, and the consumer-close timeouts would land in the captured output.
 *
 * <p>Each subclass registers its own DLQ topic and consumer group with {@link #registerDlqTopic},
 * and every context is closed after its class, so no two listener containers share a partition and
 * each class's captured output holds only its own context's logs.
 *
 * <p>Test records go through a raw {@code KafkaProducer<String, byte[]>}, never
 * {@code KafkaTemplate}: at TRACE the template logs {@code ProducerRecord::toString}, which would
 * print the payload and fail the leak assertions for the wrong reason.
 */
@SpringBootTest(
        classes = KafkaPipelineApplication.class,
        properties = {
                // Inlined rather than dynamic: logging levels are bound before @DynamicPropertySource
                // values reach the environment.
                "logging.level.io.payconductor=TRACE",
                "logging.level.org.springframework.kafka=TRACE",
                // Guards the listener's structure: a @KafkaListener method runs through
                // spring-messaging's InvocableHandlerMethod, which logs every argument at TRACE. For
                // a ConsumerRecord that is the raw key and the bytes of every header.
                "logging.level.org.springframework.messaging=TRACE",
                // DEBUG, never TRACE: at TRACE KafkaProducer logs ProducerRecord::toString, which
                // prints this class's own header values as Arrays.toString(bytes).
                "logging.level.org.apache.kafka=DEBUG"
        })
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@ExtendWith(OutputCaptureExtension.class)
abstract class AbstractKafkaPipelineIT {

    private static final String EXCEPTION_MESSAGE_HEADER = "kafka_dlt-exception-message";
    private static final String EXCEPTION_STACKTRACE_HEADER = "kafka_dlt-exception-stacktrace";

    private static final Duration COMMIT_TIMEOUT = Duration.ofSeconds(90);
    private static final Duration EVENT_TIMEOUT = Duration.ofSeconds(15);
    private static final Pattern LINE_BREAK = Pattern.compile("\\R");
    private static final String ALPHANUMERICS =
            "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789";
    private static final SecureRandom RANDOM = new SecureRandom();

    static final ConfluentKafkaContainer KAFKA =
            new ConfluentKafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.7.1"));

    static final PostgreSQLContainer<?> POSTGRES =
            new PostgreSQLContainer<>(DockerImageName.parse("postgres:17-alpine"));

    /** The digest key for this JVM run; never committed, never the same twice. */
    static final byte[] DIGEST_KEY = randomBytes(32);

    static {
        Startables.deepStart(KAFKA, POSTGRES).join();
    }

    @DynamicPropertySource
    static void infrastructure(DynamicPropertyRegistry registry) {
        registry.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
        registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        registry.add("spring.datasource.username", POSTGRES::getUsername);
        registry.add("spring.datasource.password", POSTGRES::getPassword);
        String configuredKey = Base64.getEncoder().encodeToString(DIGEST_KEY);
        registry.add("payconductor.kafka.dlq-digest-key", () -> configuredKey);
    }

    /** Points this class's context at its own DLQ topic and consumer group. */
    static void registerDlqTopic(DynamicPropertyRegistry registry, String topic, String group) {
        registry.add("payconductor.kafka.dlq-topic", () -> topic);
        registry.add("payconductor.kafka.dlq-consumer-group", () -> group);
    }

    /**
     * Creates {@code topic} with one partition if it doesn't exist yet, then sends each record and
     * waits for its acknowledgement.
     *
     * @return the offset of each record, in order
     */
    static List<Long> produce(String topic, List<ProducerRecord<String, byte[]>> records) throws Exception {
        try (Admin admin = admin()) {
            createTopic(admin, topic);
        }
        Map<String, Object> config = Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers(),
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class,
                ProducerConfig.ACKS_CONFIG, "all");
        List<Long> offsets = new ArrayList<>(records.size());
        try (KafkaProducer<String, byte[]> producer = new KafkaProducer<>(config)) {
            for (ProducerRecord<String, byte[]> record : records) {
                offsets.add(producer.send(record).get(30, SECONDS).offset());
            }
        }
        return offsets;
    }

    /** A record for partition 0 of {@code topic}. {@code key} and {@code value} may be null. */
    static ProducerRecord<String, byte[]> record(
            String topic, String key, byte[] value, List<Header> headers) {
        return new ProducerRecord<>(topic, 0, key, value, headers);
    }

    /**
     * The exception headers a dead-letter publisher adds, each carrying {@code headerMarker}. Real
     * exception messages and stack traces can quote payload fragments, which is why no header may
     * ever reach the logs.
     */
    static List<Header> deadLetterHeaders(String headerMarker) {
        byte[] message = ("Payment event rejected: " + headerMarker).getBytes(UTF_8);
        byte[] stackTrace = ("java.lang.IllegalStateException: " + headerMarker
                + "\n\tat io.payconductor.payment.application.Handler.handle(Handler.java:42)\n")
                .getBytes(UTF_8);
        return List.of(
                new RecordHeader(EXCEPTION_MESSAGE_HEADER, message),
                new RecordHeader(EXCEPTION_STACKTRACE_HEADER, stackTrace));
    }

    /** Waits until {@code group}'s committed offset on partition 0 of {@code topic} is {@code expected}. */
    static void awaitCommittedOffset(String group, String topic, long expected) {
        TopicPartition partition = new TopicPartition(topic, 0);
        try (Admin admin = admin()) {
            await().atMost(COMMIT_TIMEOUT)
                    .pollInterval(Duration.ofMillis(250))
                    .untilAsserted(() -> assertThat(committedOffset(admin, group, partition))
                            .as("committed offset of group %s on %s", group, partition)
                            .isEqualTo(expected));
        }
    }

    /**
     * Waits for a JSON log event matching {@code matcher}, and fails as an assertion, not a timeout,
     * so soft assertions can collect it.
     */
    static Map<String, Object> awaitJsonEvent(
            CapturedOutput output, Predicate<Map<String, Object>> matcher, String description) {
        try {
            return await().atMost(EVENT_TIMEOUT)
                    .pollInterval(Duration.ofMillis(500))
                    .until(() -> jsonEvents(output.getAll()).stream().filter(matcher).findFirst(),
                            Optional::isPresent)
                    .orElseThrow();
        } catch (ConditionTimeoutException e) {
            throw new AssertionError("no log event " + description + " within " + EVENT_TIMEOUT);
        }
    }

    /** Every captured line that parses as a JSON object, in output order. */
    static List<Map<String, Object>> jsonEvents(String output) {
        List<Map<String, Object>> events = new ArrayList<>();
        for (String line : lines(output)) {
            if (line.startsWith("{")) {
                try {
                    Map<String, Object> event = JsonPath.parse(line).read("$");
                    events.add(event);
                } catch (InvalidJsonException e) {
                    // Not a structured log line: the leak assertions still cover it as text.
                }
            }
        }
        return events;
    }

    /** Splits on every line terminator {@code \R} matches, not only CR and LF. */
    static List<String> lines(String output) {
        return Arrays.asList(LINE_BREAK.split(output));
    }

    static String randomAlphanumeric(int length) {
        StringBuilder text = new StringBuilder(length);
        for (int i = 0; i < length; i++) {
            text.append(ALPHANUMERICS.charAt(RANDOM.nextInt(ALPHANUMERICS.length())));
        }
        return text.toString();
    }

    static byte[] randomBytes(int length) {
        byte[] bytes = new byte[length];
        RANDOM.nextBytes(bytes);
        return bytes;
    }

    /** HMAC-SHA-256 through the JCA directly, with hex through BigInteger, independent of the digester. */
    static String independentHmacHex(byte[] key, byte[] value) throws GeneralSecurityException {
        Mac mac = Mac.getInstance("HmacSHA256");
        mac.init(new SecretKeySpec(key, "HmacSHA256"));
        return hex(mac.doFinal(value));
    }

    static String independentFingerprint(byte[] key) throws GeneralSecurityException {
        return hex(MessageDigest.getInstance("SHA-256").digest(key)).substring(0, 8);
    }

    /** Zero-padded lowercase hex. */
    static String hex(byte[] bytes) {
        if (bytes.length == 0) {
            return "";
        }
        return String.format("%0" + (bytes.length * 2) + "x", new BigInteger(1, bytes));
    }

    /**
     * {@code text} as a JSON string body, escaped the way Spring Boot's structured logging writes it:
     * {@code "}, {@code \} and {@code /} are backslash-escaped, and so are other ISO controls.
     */
    static String jsonEscaped(String text) {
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

    private static Admin admin() {
        return Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers()));
    }

    private static void createTopic(Admin admin, String topic) throws Exception {
        try {
            admin.createTopics(List.of(new NewTopic(topic, 1, (short) 1))).all().get(30, SECONDS);
        } catch (ExecutionException e) {
            // The listener's own subscription may have auto-created it already, with one partition.
            if (!(e.getCause() instanceof TopicExistsException)) {
                throw e;
            }
        }
    }

    private static long committedOffset(Admin admin, String group, TopicPartition partition)
            throws Exception {
        OffsetAndMetadata committed = admin.listConsumerGroupOffsets(group)
                .partitionsToOffsetAndMetadata()
                .get(10, SECONDS)
                .get(partition);
        return committed == null ? -1 : committed.offset();
    }

    /**
     * Text that must never appear in captured output. Each entry carries a label that names what
     * leaked without quoting it, so a failure report doesn't spread the content further.
     *
     * <p>Every form is checked raw and JSON-escaped: structured output escapes {@code "}, {@code \},
     * {@code /} and control characters, which would otherwise hide a match.
     */
    static final class ForbiddenText {

        /** Window length for partial-payload leaks (SC-001). */
        private static final int PAYLOAD_WINDOW = 16;

        /** Window length for partial digest-key leaks. */
        private static final int KEY_WINDOW = 8;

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
         * A record value: every 16-byte window, decoded as ISO-8859-1 so binary values can be searched;
         * and for values of 16 bytes or more, the whole value as hex, base64 and
         * {@code Arrays.toString}.
         */
        ForbiddenText payload(String label, byte[] value) {
            String text = new String(value, ISO_8859_1);
            for (int i = 0; i + PAYLOAD_WINDOW <= text.length(); i++) {
                addRawAndJson(label + " 16-byte window", text.substring(i, i + PAYLOAD_WINDOW));
            }
            if (value.length >= PAYLOAD_WINDOW) {
                String hex = hex(value);
                add(label + " as hex", hex);
                add(label + " as upper-case hex", hex.toUpperCase(Locale.ROOT));
                addRawAndJson(label + " as base64", Base64.getEncoder().encodeToString(value));
                add(label + " as Arrays.toString", decimal(value));
            }
            return this;
        }

        /** The digest key: its base64 form, every 8-character window of it, and its hex form. */
        ForbiddenText digestKey(byte[] key) {
            String base64 = Base64.getEncoder().encodeToString(key);
            addRawAndJson("digest key as base64", base64);
            for (int i = 0; i + KEY_WINDOW <= base64.length(); i++) {
                addRawAndJson("digest key 8-character base64 window", base64.substring(i, i + KEY_WINDOW));
            }
            String hex = hex(key);
            add("digest key as hex", hex);
            add("digest key as upper-case hex", hex.toUpperCase(Locale.ROOT));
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
                    .as("payload, header or digest-key text in the captured log output"
                            + " (label=hits and first line)")
                    .isEmpty();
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
         * rendered array, as a header marker is, still matches.
         */
        private static String decimal(byte[] bytes) {
            String rendered = Arrays.toString(bytes);
            return rendered.substring(1, rendered.length() - 1);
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
