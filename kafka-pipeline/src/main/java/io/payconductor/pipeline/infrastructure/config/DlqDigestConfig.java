package io.payconductor.pipeline.infrastructure.config;

import io.payconductor.pipeline.domain.dlq.PayloadDigester;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.Environment;

/**
 * Provides the {@link PayloadDigester} that keys the DLQ payload digests.
 *
 * <p>The key is read from the {@link Environment} by hand rather than bound through
 * {@code @ConfigurationProperties}, whose binding failures can render the rejected value: every
 * error about this setting must name it without echoing it. The bean is created with the other
 * singletons, before any listener container starts, so a key the digester rejects stops startup
 * before a single DLQ record is consumed.
 */
@Configuration(proxyBeanMethods = false)
public class DlqDigestConfig {

    private static final String DIGEST_KEY_PROPERTY = "payconductor.kafka.dlq-digest-key";

    /** How errors name the setting: the property and its documented environment variable. */
    private static final String SETTING_LABEL = DIGEST_KEY_PROPERTY + " (env PAYCONDUCTOR_DLQ_DIGEST_KEY)";

    @Bean
    public PayloadDigester payloadDigester(Environment environment) {
        return PayloadDigester.fromBase64Key(SETTING_LABEL, environment.getProperty(DIGEST_KEY_PROPERTY));
    }
}
