package io.payconductor.pipeline.infrastructure.dlq;

import static java.nio.charset.StandardCharsets.US_ASCII;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.SoftAssertions.assertSoftly;

import java.io.ByteArrayOutputStream;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Header;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

/**
 * The DLQ consumer's success path through a real broker: one complete identity event per record,
 * and no payload, header or key content anywhere in the output (US1, US2 AS1 and AS3, FR-015).
 */
class DeadLetterQueueConsumerIT extends AbstractKafkaPipelineIT {

    private static final String TOPIC = "payment.events.dlq.consumer-it";
    private static final String GROUP = "kafka-pipeline-dlq.consumer-it";

    /** The logger of the DLQ alert line, as named in contracts/dlq-log-event.md. */
    private static final String CONSUMER_LOGGER =
            "io.payconductor.pipeline.infrastructure.dlq.DeadLetterQueueConsumer";

    private static final String MESSAGE_PREFIX = "DLQ message received ";

    /** A {@code name=value} pair of the message text; only the key is quoted, with \" and \\ escapes. */
    private static final Pattern MESSAGE_PAIR =
            Pattern.compile(" (dlq_[a-z_]+)=(\"(?:[^\"\\\\]|\\\\.)*\"|[^ ]*)");

    @DynamicPropertySource
    static void dlqTopic(DynamicPropertyRegistry registry) {
        registerDlqTopic(registry, TOPIC, GROUP);
    }

    @Test
    void should_log_one_payload_free_identity_event_per_record_when_consuming_the_dlq_corpus(
            CapturedOutput output) throws Exception {
        String marker = randomAlphanumeric(24);
        String headerMarker = randomAlphanumeric(24);
        List<Header> headers = deadLetterHeaders(headerMarker);
        byte[] repeated = ascii(randomAlphanumeric(64) + marker + randomAlphanumeric(16));
        Sent firstIdentical = Sent.keyed("first identical payload", repeated);
        Sent secondIdentical = Sent.keyed("second identical payload", repeated.clone());
        List<Sent> corpus = List.of(
                Sent.keyed("JSON payload", jsonPayload(marker)),
                Sent.keyed("8 KiB payload", largePayload(marker)),
                Sent.keyed("non-UTF-8 payload", nonUtf8Payload(marker)),
                Sent.keyed("empty value", new byte[0]),
                Sent.keyed("tombstone", null),
                new Sent("null key", null, ascii(randomAlphanumeric(40) + marker), "<absent>"),
                new Sent("CR LF key", "k1\r\nFORGED dlq_topic=x", ascii(randomAlphanumeric(40) + marker),
                        "k1\\u000d\\u000aFORGED dlq_topic=x"),
                firstIdentical,
                secondIdentical);
        List<ProducerRecord<String, byte[]>> records = new ArrayList<>();
        for (Sent sent : corpus) {
            records.add(record(TOPIC, sent.key(), sent.value(), headers));
        }

        List<Long> offsets = produce(TOPIC, records);
        awaitCommittedOffset(GROUP, TOPIC, offsets.getLast() + 1);

        String all = output.getAll();
        List<Map<String, Object>> alerts = jsonEvents(all).stream()
                .filter(event -> CONSUMER_LOGGER.equals(event.get("logger_name")))
                .filter(event -> "ERROR".equals(event.get("level")))
                .toList();
        ForbiddenText forbidden = new ForbiddenText()
                .marker("payload marker", marker)
                .marker("header marker", headerMarker)
                .digestKey(DIGEST_KEY);
        for (Sent sent : corpus) {
            if (sent.value() != null) {
                forbidden.payload(sent.label(), sent.value());
            }
            // The JSON console escapes CR and LF, so the FORGED-line check alone can't see a key
            // that reached the output without neutralisation. Its raw and escaped forms can.
            if (sent.key() != null && !sent.key().equals(sent.expectedKey())) {
                forbidden.marker("un-neutralised " + sent.label(), sent.key());
            }
        }
        String fingerprint = independentFingerprint(DIGEST_KEY);
        List<Map<String, String>> expectedEvents = new ArrayList<>();
        for (int i = 0; i < corpus.size(); i++) {
            expectedEvents.add(expectedFields(corpus.get(i), offsets.get(i), fingerprint));
        }

        assertSoftly(softly -> {
            softly.check(() -> forbidden.assertAbsentFrom(all));
            softly.check(() -> assertThat(lineNumbersStartingWith(all, "FORGED"))
                    .as("numbers of the lines forged by the CR LF key")
                    .isEmpty());
            softly.check(() -> assertThat(alerts)
                    .as("ERROR events from %s, one per record", CONSUMER_LOGGER)
                    .hasSize(corpus.size()));
            for (int i = 0; i < corpus.size(); i++) {
                Sent sent = corpus.get(i);
                Map<String, String> expected = expectedEvents.get(i);
                softly.check(() -> assertThat(alerts)
                        .as("alert events for the %s at offset %s", sent.label(), expected.get("dlq_offset"))
                        .filteredOn(event -> expected.get("dlq_offset").equals(event.get("dlq_offset")))
                        .singleElement()
                        .satisfies(event -> {
                            assertThat(dlqMembers(event)).as("dlq_* members").isEqualTo(expected);
                            assertThat((String) event.get("message")).startsWith(MESSAGE_PREFIX);
                            assertThat(messagePairs((String) event.get("message")))
                                    .as("name=value pairs of the message text")
                                    .isEqualTo(expected);
                        }));
            }
            long firstOffset = offsets.get(corpus.indexOf(firstIdentical));
            long secondOffset = offsets.get(corpus.indexOf(secondIdentical));
            softly.check(() -> assertThat(digestAt(alerts, secondOffset))
                    .as("digest of the second identical payload")
                    .isNotNull()
                    .isEqualTo(digestAt(alerts, firstOffset)));
        });
    }

    private static Map<String, String> expectedFields(Sent sent, long offset, String fingerprint)
            throws Exception {
        Map<String, String> expected = new LinkedHashMap<>();
        expected.put("dlq_topic", TOPIC);
        expected.put("dlq_partition", "0");
        expected.put("dlq_offset", Long.toString(offset));
        expected.put("dlq_record_key", sent.expectedKey());
        expected.put("dlq_payload_size",
                sent.value() == null ? "<null>" : Integer.toString(sent.value().length));
        expected.put("dlq_payload_digest",
                sent.value() == null ? "<null>" : independentHmacHex(DIGEST_KEY, sent.value()));
        expected.put("dlq_digest_key_fingerprint", fingerprint);
        return expected;
    }

    /** Every top-level member whose name starts with {@code dlq_}, with its JSON value as parsed. */
    private static Map<String, Object> dlqMembers(Map<String, Object> event) {
        Map<String, Object> members = new LinkedHashMap<>();
        event.forEach((name, value) -> {
            if (name.startsWith("dlq_")) {
                members.put(name, value);
            }
        });
        return members;
    }

    /**
     * The {@code name=value} pairs after the prefix, with the key's surrounding quotes removed. A
     * repeated name would be a forged pair, so it is kept under a suffixed name and breaks equality.
     */
    private static Map<String, String> messagePairs(String message) {
        Map<String, String> pairs = new LinkedHashMap<>();
        Matcher matcher = MESSAGE_PAIR.matcher(message);
        while (matcher.find()) {
            String value = matcher.group(2);
            if (value.startsWith("\"")) {
                value = value.substring(1, value.length() - 1);
            }
            String name = matcher.group(1);
            while (pairs.containsKey(name)) {
                name = name + "#repeated";
            }
            pairs.put(name, value);
        }
        return pairs;
    }

    /** 1-based numbers only, so a failure doesn't print the captured output. */
    private static List<Integer> lineNumbersStartingWith(String output, String prefix) {
        List<String> lines = lines(output);
        List<Integer> numbers = new ArrayList<>();
        for (int i = 0; i < lines.size(); i++) {
            if (lines.get(i).startsWith(prefix)) {
                numbers.add(i + 1);
            }
        }
        return numbers;
    }

    private static Object digestAt(List<Map<String, Object>> alerts, long offset) {
        return alerts.stream()
                .filter(event -> Long.toString(offset).equals(event.get("dlq_offset")))
                .map(event -> event.get("dlq_payload_digest"))
                .findFirst()
                .orElse(null);
    }

    /**
     * JSON-shaped, with structural runs shorter than 16 characters, so every 16-byte window holds
     * random characters that can't match logged metadata.
     */
    private static byte[] jsonPayload(String marker) {
        return ascii("{\"ref\":\"" + randomAlphanumeric(12) + "\",\"memo\":\"" + marker
                + "\",\"amt\":\"" + randomAlphanumeric(8) + "\"}");
    }

    /** Exactly 8 KiB of alphanumerics, the marker in the middle. */
    private static byte[] largePayload(String marker) {
        int head = 4096;
        return ascii(randomAlphanumeric(head) + marker + randomAlphanumeric(8192 - head - marker.length()));
    }

    /** Bytes no UTF-8 decoder round-trips: a bad continuation, 0xFF, 0xFE and a lone continuation. */
    private static byte[] nonUtf8Payload(String marker) {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        bytes.writeBytes(ascii(randomAlphanumeric(8)));
        bytes.writeBytes(new byte[] {
            (byte) 0xC3, (byte) 0x28, (byte) 0xFF, (byte) 0xFE, (byte) 0x80, (byte) 0xBF});
        bytes.writeBytes(ascii(marker + randomAlphanumeric(8)));
        return bytes.toByteArray();
    }

    private static byte[] ascii(String text) {
        return text.getBytes(US_ASCII);
    }

    /**
     * One corpus record.
     *
     * @param label names the record in failure reports without quoting it
     * @param expectedKey the {@code dlq_record_key} value the record must log, written out by hand
     */
    private record Sent(String label, String key, byte[] value, String expectedKey) {

        /** A record keyed by a random UUID, which neutralisation leaves unchanged. */
        static Sent keyed(String label, byte[] value) {
            String key = UUID.randomUUID().toString();
            return new Sent(label, key, value, key);
        }
    }
}
