package io.payconductor.pipeline.infrastructure.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.junit.jupiter.api.Named.named;
import static org.junit.jupiter.params.provider.Arguments.arguments;

import io.payconductor.pipeline.KafkaPipelineApplication;
import io.payconductor.pipeline.domain.dlq.InvalidDigestKeyException;
import io.payconductor.pipeline.domain.dlq.InvalidDigestKeyException.Reason;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.stream.Stream;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.springframework.boot.autoconfigure.flyway.FlywayAutoConfiguration;
import org.springframework.boot.autoconfigure.jdbc.DataSourceAutoConfiguration;
import org.springframework.boot.autoconfigure.orm.jpa.HibernateJpaAutoConfiguration;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.core.NestedExceptionUtils;

/**
 * Starts the real kafka-pipeline application with each kind of invalid digest key, and checks that
 * startup fails on the key itself, before any Kafka consumer exists, with an error that names the
 * setting and never the value (SC-004, FR-008, FR-009, US3 AS1 to AS3).
 *
 * <p>No broker or Docker is needed. The digester bean is created with the other singletons, and
 * listener containers start only after them, so the refresh fails before anything connects. The
 * datasource, JPA and Flyway auto-configuration are excluded so nothing reaches for a database.
 *
 * <p>The key is a command-line argument, which outranks a {@code PAYCONDUCTOR_DLQ_DIGEST_KEY} set
 * on the machine. spring-core's {@code SimpleCommandLineArgsParser} keeps an empty value after
 * {@code =}, so the empty case reaches the digester rather than failing in the parser.
 */
@ExtendWith(OutputCaptureExtension.class)
class DigestKeyStartupFailureIT {

    private static final String KEY_PROPERTY = "payconductor.kafka.dlq-digest-key";
    private static final String LABEL = KEY_PROPERTY + " (env PAYCONDUCTOR_DLQ_DIGEST_KEY)";

    /** kafka-clients logs this at INFO from every {@code KafkaConsumer} constructor. */
    private static final String CONSUMER_CREATED = "ConsumerConfig values:";

    private static final String EXCLUDED_AUTO_CONFIGURATION = String.join(",",
            DataSourceAutoConfiguration.class.getName(),
            HibernateJpaAutoConfiguration.class.getName(),
            FlywayAutoConfiguration.class.getName());

    /** Nothing normally listens on TCP port 1, so a consumer can't join a real group through it. */
    private static final String UNREACHABLE_BROKER = "127.0.0.1:1";

    /** Window length for a partial echo of the value, as for the digest key in the DLQ ITs. */
    private static final int ECHO_WINDOW = 8;

    private static final String ALPHANUMERICS =
            "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789";
    private static final SecureRandom RANDOM = new SecureRandom();

    static Stream<Arguments> invalidKeys() {
        byte[] shortKey = new byte[31];
        RANDOM.nextBytes(shortKey);
        return Stream.of(
                arguments(named("empty value", ""), Reason.MISSING, "base64"),
                arguments(named("whitespace only", "  \t  "), Reason.MISSING, "base64"),
                arguments(named("not-base64-<random>", "not-base64-" + randomAlphanumeric(24)),
                        Reason.NOT_BASE64, "base64"),
                arguments(named("random 31-byte key", Base64.getEncoder().encodeToString(shortKey)),
                        Reason.TOO_SHORT, "32 bytes"));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("invalidKeys")
    void should_fail_startup_before_creating_a_consumer_when_the_digest_key_is_invalid(
            String configured, Reason reason, String requirement, CapturedOutput output) {
        Throwable failure = catchThrowable(() -> start(configured));

        assertThat(failure).as("startup failure").isNotNull();
        assertThat(NestedExceptionUtils.getMostSpecificCause(failure))
                .as("root cause of the startup failure")
                .isInstanceOfSatisfying(InvalidDigestKeyException.class, rootCause -> {
                    assertThat(rootCause.reason()).isEqualTo(reason);
                    assertThat(rootCause.getMessage()).contains(LABEL).contains(requirement);
                });
        String all = output.getAll();
        assertThat(all).as("reported startup failure naming the setting").contains(LABEL);
        assertThat(all).as("evidence that a Kafka consumer was created").doesNotContain(CONSUMER_CREATED);
        assertThat(echoes(all, configured)).as("forms of the supplied value in the output").isEmpty();
        assertThat(echoes(stackTrace(failure), configured))
                .as("forms of the supplied value in the rendered stack trace")
                .isEmpty();
    }

    /**
     * Runs the application with {@code configuredKey}. A context that starts anyway is closed at
     * once, so a regression fails the assertions instead of leaving a consumer polling for the rest
     * of the run, and its consumer points at a closed port rather than a local broker it could join.
     */
    private static void start(String configuredKey) {
        new SpringApplicationBuilder(KafkaPipelineApplication.class)
                .run("--" + KEY_PROPERTY + "=" + configuredKey,
                        "--spring.autoconfigure.exclude=" + EXCLUDED_AUTO_CONFIGURATION,
                        "--spring.kafka.bootstrap-servers=" + UNREACHABLE_BROKER,
                        // Pinned so a quieter configured level can't hide a consumer's creation.
                        "--logging.level.org.apache.kafka.clients.consumer.ConsumerConfig=INFO",
                        "--logging.level.io.payconductor=TRACE")
                .close();
    }

    /**
     * Which forms of {@code configured} appear in {@code text}: the whole value and each 8-character
     * window, raw and JSON-escaped. Each form is named by its offset, so a failure report doesn't
     * quote the value. A blank value has nothing distinctive to look for.
     */
    private static List<String> echoes(String text, String configured) {
        List<String> found = new ArrayList<>();
        if (configured.isBlank()) {
            return found;
        }
        addIfPresent(found, text, configured, "whole value");
        for (int i = 0; i + ECHO_WINDOW <= configured.length(); i++) {
            addIfPresent(found, text, configured.substring(i, i + ECHO_WINDOW), "window at " + i);
        }
        return found;
    }

    private static void addIfPresent(List<String> found, String text, String form, String name) {
        if (text.contains(form)) {
            found.add(name);
        }
        if (text.contains(jsonEscaped(form))) {
            found.add(name + " (JSON-escaped)");
        }
    }

    /**
     * Escapes the characters the test values can hold the way Spring Boot's structured logging
     * writes them. Base64 and the alphanumeric values contain no quote, backslash or control
     * character, so {@code /} is the only one that changes.
     */
    private static String jsonEscaped(String text) {
        return text.replace("/", "\\/");
    }

    private static String stackTrace(Throwable failure) {
        StringWriter rendered = new StringWriter();
        failure.printStackTrace(new PrintWriter(rendered));
        return rendered.toString();
    }

    private static String randomAlphanumeric(int length) {
        StringBuilder text = new StringBuilder(length);
        for (int i = 0; i < length; i++) {
            text.append(ALPHANUMERICS.charAt(RANDOM.nextInt(ALPHANUMERICS.length())));
        }
        return text.toString();
    }
}
