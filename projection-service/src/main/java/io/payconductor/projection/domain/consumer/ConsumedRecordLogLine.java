package io.payconductor.projection.domain.consumer;

import java.util.OptionalInt;

/**
 * The identity of one consumed payment event, as written to the projection consumer's DEBUG line:
 * its coordinates and the byte length of its value. It never holds the value, the key, the headers
 * or the timestamp, so neither {@link #message()} nor {@link #toString()} can leak payload content.
 *
 * <p>It validates nothing, so building or rendering a line can never be the reason a record fails
 * to process. Its producer reads every component from a Kafka record, so Kafka's own rules
 * guarantee the ranges: the topic is a legal topic name, the partition and offset are
 * non-negative, and a present size is non-negative. Build it through {@link #withValue} or
 * {@link #withoutValue}: the canonical constructor is public only because a record can't hide it,
 * and a null {@code payloadSize} would make {@link #message()} throw.
 *
 * @param topic the topic the record was read from
 * @param partition the record's partition
 * @param offset the record's offset within its partition
 * @param payloadSize the byte length of the record's value as received from the broker, or empty
 *     when the record has no value (a tombstone)
 */
public record ConsumedRecordLogLine(
        String topic,
        int partition,
        long offset,
        OptionalInt payloadSize) {

    /**
     * Rendered in place of the size when the record has no value (a tombstone). kafka-pipeline's
     * DLQ alert line uses the same marker, so one search finds missing values in both services.
     */
    public static final String NULL_VALUE = "<null>";

    /**
     * A line for a record whose value is present, an empty value included.
     *
     * @param payloadSizeBytes the value's byte length as received from the broker, {@code 0} for an
     *     empty value
     */
    public static ConsumedRecordLogLine withValue(
            String topic, int partition, long offset, int payloadSizeBytes) {
        return new ConsumedRecordLogLine(
                topic, partition, offset, OptionalInt.of(payloadSizeBytes));
    }

    /** A line for a record with no value (a tombstone). Its size renders as {@link #NULL_VALUE}. */
    public static ConsumedRecordLogLine withoutValue(String topic, int partition, long offset) {
        return new ConsumedRecordLogLine(topic, partition, offset, OptionalInt.empty());
    }

    /**
     * {@code Received payment event:} followed by {@code topic}, {@code partition}, {@code offset}
     * and {@code payload_size} as {@code name=value}, in that order, separated by single spaces:
     * {@code Received payment event: topic=payment.events partition=2 offset=17 payload_size=245}.
     *
     * <p>Numbers are plain decimal, with no grouping or locale formatting. Kafka limits topic names
     * to {@code [a-zA-Z0-9._-]} and the other values are numbers or {@link #NULL_VALUE}, so none
     * needs quoting.
     */
    public String message() {
        String size = payloadSize.isPresent()
                ? Integer.toString(payloadSize.getAsInt())
                : NULL_VALUE;
        return "Received payment event: topic=" + topic
                + " partition=" + partition
                + " offset=" + offset
                + " payload_size=" + size;
    }
}
