package io.payconductor.projection.infrastructure.consumer;

import io.payconductor.projection.domain.consumer.ConsumedRecordLogLine;
import io.smallrye.reactive.messaging.annotations.Blocking;
import io.smallrye.reactive.messaging.kafka.api.IncomingKafkaRecordMetadata;
import jakarta.enterprise.context.ApplicationScoped;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.eclipse.microprofile.reactive.messaging.Acknowledgment;
import org.eclipse.microprofile.reactive.messaging.Incoming;
import org.jboss.logging.Logger;

/**
 * Consumes domain events from the payment.events topic and updates read-optimized projections.
 *
 * <p>{@code @Blocking} ensures the handler runs on a worker thread, keeping the reactive event loop
 * free for I/O. Required here because projection updates involve database writes.
 *
 * <p>Logging: each record gets one DEBUG line with its topic, partition, offset and the byte length
 * of its value ({@link ConsumedRecordLogLine}), never its value, key or headers. Payment events
 * carry merchant idempotency keys and processor failure text, and log storage is kept longer and
 * read more widely than the topic. So never log {@code eventJson}, {@code metadata}, the record's
 * key or headers, or {@code metadata.getRecord()}, whose {@code toString()} prints the key, the
 * headers and the value. To read a record, fetch it from the topic at the logged coordinates.
 *
 * <p>{@code eventJson} must stay the first parameter, even while the method doesn't read it.
 * SmallRye takes the method's shape from its first parameter: a payload, not a {@code Message},
 * makes this a payload subscriber, acknowledged after the method returns ({@code POST_PROCESSING},
 * which {@link Acknowledgment} also pins). {@code metadata} is the
 * {@link IncomingKafkaRecordMetadata} the Kafka connector attaches to every record, so it is never
 * null on this channel. {@code PaymentEventConsumerIT} guards that: if a connector upgrade attached
 * another type, the argument would be null and, with DEBUG on, every record would fail and stop the
 * channel.
 */
@ApplicationScoped
public class PaymentEventConsumer {

    private static final Logger log = Logger.getLogger(PaymentEventConsumer.class);

    @Incoming("payment-events")
    @Acknowledgment(Acknowledgment.Strategy.POST_PROCESSING)
    @Blocking
    public void onPaymentEvent(
            String eventJson, IncomingKafkaRecordMetadata<String, String> metadata) {
        // Phase 1: deserialise and route to the appropriate projection handler
        // Phase 2: schema-aware deserialisation via Confluent Schema Registry / Avro
        if (log.isDebugEnabled()) {
            log.debug(lineFor(metadata.getRecord()).message());
        }
    }

    /**
     * The record's coordinates and value size. Nothing else is read from the record: not its
     * value, key, headers or timestamp.
     */
    private static ConsumedRecordLogLine lineFor(ConsumerRecord<?, ?> record) {
        int payloadSize = record.serializedValueSize();
        if (payloadSize == ConsumerRecord.NULL_SIZE) {
            return ConsumedRecordLogLine.withoutValue(
                    record.topic(), record.partition(), record.offset());
        }
        return ConsumedRecordLogLine.withValue(
                record.topic(), record.partition(), record.offset(), payloadSize);
    }
}
