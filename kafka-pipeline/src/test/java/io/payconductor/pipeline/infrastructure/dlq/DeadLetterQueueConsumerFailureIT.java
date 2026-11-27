package io.payconductor.pipeline.infrastructure.dlq;

import static java.nio.charset.StandardCharsets.US_ASCII;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.SoftAssertions.assertSoftly;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.when;

import io.payconductor.pipeline.domain.dlq.PayloadDigestException;
import io.payconductor.pipeline.domain.dlq.PayloadDigester;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoBean;

/**
 * The DLQ consumer's failure path through spring-kafka's default error handling: when handling a
 * record throws, the retries, the give-up line and the commit carry no payload or header content
 * (FR-014), and the record is committed past as before (FR-015).
 */
class DeadLetterQueueConsumerFailureIT extends AbstractKafkaPipelineIT {

    private static final String TOPIC = "payment.events.dlq.failure-it";
    private static final String GROUP = "kafka-pipeline-dlq.failure-it";

    /**
     * Replaces the configured digester. The consumer's only call that can fail is the digest, and
     * the JCA failure it wraps can't be provoked from outside with a valid key.
     */
    @MockitoBean
    private PayloadDigester digester;

    @DynamicPropertySource
    static void dlqTopic(DynamicPropertyRegistry registry) {
        registerDlqTopic(registry, TOPIC, GROUP);
    }

    @Test
    void should_keep_value_and_headers_out_of_error_handling_output_when_digesting_fails(
            CapturedOutput output) throws Exception {
        // Stubbed before producing: the listener is already polling, and the mock resets after this
        // method, so everything below waits for the failure path to finish.
        when(digester.digestHex(any()))
                .thenThrow(new PayloadDigestException("HMAC-SHA-256 computation failed", null));
        when(digester.keyFingerprint()).thenReturn("0badf00d");
        String marker = randomAlphanumeric(24);
        String headerMarker = randomAlphanumeric(24);
        // Non-null: a tombstone never reaches digestHex.
        byte[] value = ("{\"ref\":\"" + randomAlphanumeric(12) + "\",\"memo\":\"" + marker + "\"}")
                .getBytes(US_ASCII);

        long offset = produce(TOPIC, List.of(
                record(TOPIC, UUID.randomUUID().toString(), value, deadLetterHeaders(headerMarker))))
                .getFirst();
        // The default error handler commits past the record once it gives up, right after it logs
        // the give-up line on the same consumer thread.
        awaitCommittedOffset(GROUP, TOPIC, offset + 1);

        Pattern exhausted =
                Pattern.compile("Backoff .+ exhausted for " + Pattern.quote(TOPIC + "-0@" + offset));
        ForbiddenText forbidden = new ForbiddenText()
                .marker("payload marker", marker)
                .marker("header marker", headerMarker)
                .payload("failing payload", value)
                .digestKey(DIGEST_KEY);

        assertSoftly(softly -> {
            softly.check(() -> {
                Map<String, Object> giveUp = awaitJsonEvent(output,
                        event -> event.get("message") instanceof String message
                                && exhausted.matcher(message).matches(),
                        "giving up on " + TOPIC + "-0@" + offset);
                assertThat((String) giveUp.get("stack_trace"))
                        .as("cause of the give-up line")
                        .contains(PayloadDigestException.class.getName());
            });
            softly.check(() -> forbidden.assertAbsentFrom(output.getAll()));
        });
    }
}
