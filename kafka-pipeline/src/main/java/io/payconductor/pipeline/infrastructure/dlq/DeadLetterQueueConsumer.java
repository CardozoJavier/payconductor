package io.payconductor.pipeline.infrastructure.dlq;

import io.payconductor.pipeline.domain.dlq.DlqLogEvent;
import io.payconductor.pipeline.domain.dlq.PayloadDigester;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.spi.LoggingEventBuilder;
import org.springframework.kafka.listener.MessageListener;
import org.springframework.stereotype.Component;

/**
 * Raises one ERROR alert line for every record that reaches the dead-letter topic. The line
 * identifies the record without carrying its content.
 *
 * <p>Dead-lettered records can hold cardholder or merchant data, and log storage is retained,
 * replicated and read far more widely than the topic. So the line holds only the record's
 * coordinates, its neutralised key, the value's byte length, an HMAC-SHA-256 digest of the exact
 * value bytes and the digest key's fingerprint (see {@link DlqLogEvent}). The value itself is never
 * decoded or logged. To inspect a record, fetch it at the logged coordinates and check it against
 * the digest.
 *
 * <p>This is a plain {@link MessageListener}, deliberately not a {@code @KafkaListener} method.
 * {@code DlqListenerConfig} registers it on Boot's listener container factory, and the container
 * calls {@link #onMessage} directly. A {@code @KafkaListener} method would instead run through two
 * adapter layers, and each writes its own line. spring-kafka's
 * {@code RecordMessagingMessageListenerAdapter} logs the converted message at DEBUG
 * ({@code Processing [...]}). spring-messaging's {@code InvocableHandlerMethod} logs the method's
 * arguments at TRACE ({@code Arguments: [...]}, through {@code ConsumerRecord.toString}: the raw
 * key and every header's bytes, the dead-letter exception headers included). With no adapter,
 * neither line exists at any log level.
 *
 * <p>The value is deserialised as raw bytes for this listener only, so the size and digest match the
 * bytes stored in the topic even when they aren't valid UTF-8. The topic and consumer group come
 * from {@code payconductor.kafka.dlq-topic} and {@code payconductor.kafka.dlq-consumer-group}; the
 * container factory, acknowledgement and error handling are Boot's defaults.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class DeadLetterQueueConsumer implements MessageListener<String, byte[]> {

    private final PayloadDigester digester;

    /** Logs the alert line for one dead-lettered record. */
    @Override
    public void onMessage(ConsumerRecord<String, byte[]> record) {
        DlqLogEvent event = DlqLogEvent.of(record.topic(), record.partition(), record.offset(),
                record.key(), record.value(), digester);
        LoggingEventBuilder alert = log.atError().setMessage(event.message());
        event.fields().forEach(alert::addKeyValue);
        alert.log();
    }
}
