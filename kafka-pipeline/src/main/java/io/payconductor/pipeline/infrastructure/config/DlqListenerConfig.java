package io.payconductor.pipeline.infrastructure.config;

import io.payconductor.pipeline.infrastructure.dlq.DeadLetterQueueConsumer;
import java.util.Collection;
import java.util.List;
import java.util.Properties;
import java.util.regex.Pattern;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.KafkaListenerConfigurer;
import org.springframework.kafka.config.KafkaListenerEndpoint;
import org.springframework.kafka.config.KafkaListenerEndpointRegistrar;
import org.springframework.kafka.listener.MessageListener;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.kafka.support.TopicPartitionOffset;
import org.springframework.kafka.support.converter.MessageConverter;

/**
 * Registers {@link DeadLetterQueueConsumer} with the listener endpoint registry as a plain
 * {@link MessageListener}, which the listener container invokes directly.
 *
 * <p>The consumer is deliberately not a {@code @KafkaListener} method. Such a method runs through
 * spring-kafka's messaging adapter and spring-messaging's {@code InvocableHandlerMethod}, which log
 * the converted message at DEBUG and every method argument at TRACE. For a {@code ConsumerRecord}
 * argument the TRACE line is {@code ConsumerRecord.toString}: the raw key and the bytes of every
 * header, dead-letter exception headers included. A plain listener has no adapter, so neither line
 * can be written at any level, and the protection doesn't depend on a log level.
 *
 * <p>The endpoint is registered without a factory, so the registrar resolves Boot's
 * {@code kafkaListenerContainerFactory} exactly as it does for an annotated listener: Boot's
 * consumer settings, ack mode and default error handler apply to this container unchanged. The
 * topic and group placeholders are the ones the annotation used, and the only consumer override is
 * the value deserializer, for this listener only.
 *
 * <p>One difference from an annotated listener: the factory copies its endpoint-level settings
 * (record filter strategy, ack-discarded, reply template, batch-listener default) only onto
 * spring-kafka's {@code AbstractKafkaListenerEndpoint}, which this endpoint deliberately doesn't
 * extend. So a {@code RecordFilterStrategy} bean added later would reach annotated listeners
 * through Boot's factory, but not this one. No such bean exists today, and this listener sends no
 * replies.
 */
@Configuration(proxyBeanMethods = false)
public class DlqListenerConfig implements KafkaListenerConfigurer {

    /** The container's id in the endpoint registry, and the prefix of its consumer thread names. */
    private static final String LISTENER_ID = "dlq-consumer";

    private final DeadLetterQueueConsumer consumer;
    private final String topic;
    private final String groupId;

    public DlqListenerConfig(
            DeadLetterQueueConsumer consumer,
            @Value("${payconductor.kafka.dlq-topic:payment.events.dlq}") String topic,
            @Value("${payconductor.kafka.dlq-consumer-group:kafka-pipeline-dlq}") String groupId) {
        this.consumer = consumer;
        this.topic = topic;
        this.groupId = groupId;
    }

    @Override
    public void configureKafkaListeners(KafkaListenerEndpointRegistrar registrar) {
        // Raw bytes, so the logged size and digest match the stored value even when it isn't UTF-8.
        Properties consumerProperties = new Properties();
        consumerProperties.setProperty(
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        registrar.registerEndpoint(
                new RecordListenerEndpoint(LISTENER_ID, topic, groupId, consumerProperties, consumer));
    }

    /**
     * An endpoint whose container calls a {@link MessageListener} directly. spring-kafka's own
     * endpoint base class always wraps the listener in a messaging adapter, so this implements the
     * interface instead. Every setting it leaves {@code null} falls back to the container factory.
     */
    private static final class RecordListenerEndpoint implements KafkaListenerEndpoint {

        private final String id;
        private final String topic;
        private final String groupId;
        private final Properties consumerProperties;
        private final MessageListener<String, byte[]> listener;

        private RecordListenerEndpoint(String id, String topic, String groupId,
                Properties consumerProperties, MessageListener<String, byte[]> listener) {
            this.id = id;
            this.topic = topic;
            this.groupId = groupId;
            this.consumerProperties = consumerProperties;
            this.listener = listener;
        }

        @Override
        public String getId() {
            return id;
        }

        @Override
        public String getGroupId() {
            return groupId;
        }

        /** No container group: that is a lifecycle grouping, not the consumer group. */
        @Override
        public String getGroup() {
            return null;
        }

        @Override
        public Collection<String> getTopics() {
            return List.of(topic);
        }

        @Override
        public TopicPartitionOffset[] getTopicPartitionsToAssign() {
            return new TopicPartitionOffset[0];
        }

        @Override
        public Pattern getTopicPattern() {
            return null;
        }

        @Override
        public String getClientIdPrefix() {
            return null;
        }

        @Override
        public Integer getConcurrency() {
            return null;
        }

        @Override
        public Boolean getAutoStartup() {
            return null;
        }

        @Override
        public Properties getConsumerProperties() {
            return consumerProperties;
        }

        /** Installs the listener as is. The factory's message converter has nothing to convert. */
        @Override
        public void setupListenerContainer(
                MessageListenerContainer listenerContainer, MessageConverter messageConverter) {
            listenerContainer.setupMessageListener(listener);
        }

        /** Applies to listener replies only, and this listener sends none. */
        @Override
        public boolean isSplitIterables() {
            return true;
        }

        @Override
        public String toString() {
            return getClass().getSimpleName() + "[" + id + "] topic='" + topic + "'";
        }
    }
}
