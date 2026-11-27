package io.payconductor.pipeline.infrastructure.dlq;

import io.payconductor.pipeline.domain.dlq.DlqLogEvent;
import io.payconductor.pipeline.domain.dlq.PayloadDigester;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.spi.LoggingEventBuilder;
import org.springframework.kafka.annotation.KafkaListener;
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
 * <p>The value is deserialised as raw bytes for this listener only, so the size and digest match the
 * bytes stored in the topic even when they aren't valid UTF-8. Topic, consumer group, container
 * factory, acknowledgement and error handling are Boot's defaults.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class DeadLetterQueueConsumer {

    private final PayloadDigester digester;

    /**
     * Logs the alert line for one dead-lettered record.
     *
     * <p>The raw {@link ConsumerRecord} is deliberately the only parameter, with no {@code @Payload}
     * or {@code @Header} arguments. spring-kafka then skips message conversion: its DEBUG
     * {@code Processing [...]} line prints an empty placeholder instead of the payload and every
     * header, and no conversion error can quote the payload. A converted parameter would bring both
     * leaks back.
     */
    @KafkaListener(
            topics = "${payconductor.kafka.dlq-topic:payment.events.dlq}",
            groupId = "${payconductor.kafka.dlq-consumer-group:kafka-pipeline-dlq}",
            properties = ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG
                    + "=org.apache.kafka.common.serialization.ByteArrayDeserializer"
    )
    public void onDeadLetter(ConsumerRecord<String, byte[]> record) {
        DlqLogEvent event = DlqLogEvent.of(record.topic(), record.partition(), record.offset(),
                record.key(), record.value(), digester);
        LoggingEventBuilder alert = log.atError().setMessage(event.message());
        event.fields().forEach(alert::addKeyValue);
        alert.log();
    }
}
