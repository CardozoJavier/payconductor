package io.payconductor.projection.domain.consumer;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

class ConsumedRecordLogLineTest {

    private static final String TOPIC = "payment.events";

    @Test
    void should_label_topic_partition_offset_and_size_when_record_has_a_value() {
        ConsumedRecordLogLine line = ConsumedRecordLogLine.withValue(TOPIC, 2, 17L, 245);

        assertThat(line.message()).isEqualTo("Received payment event: topic=payment.events"
                + " partition=2 offset=17 payload_size=245");
    }

    @Test
    void should_log_size_zero_when_value_is_empty() {
        ConsumedRecordLogLine line = ConsumedRecordLogLine.withValue(TOPIC, 1, 40L, 0);

        assertThat(line.message()).isEqualTo("Received payment event: topic=payment.events"
                + " partition=1 offset=40 payload_size=0");
    }

    @Test
    void should_log_no_value_marker_when_record_has_no_value() {
        ConsumedRecordLogLine line = ConsumedRecordLogLine.withoutValue(TOPIC, 0, 41L);

        assertThat(line.message()).isEqualTo("Received payment event: topic=payment.events"
                + " partition=0 offset=41 payload_size=<null>");
    }

    @Test
    void should_render_offset_and_size_exactly_when_they_are_at_their_maximum() {
        // At these values a narrowing cast would render offset=-1, and digit grouping would add
        // separators.
        ConsumedRecordLogLine line =
                ConsumedRecordLogLine.withValue(TOPIC, 2, Long.MAX_VALUE, Integer.MAX_VALUE);

        assertThat(line.message()).isEqualTo("Received payment event: topic=payment.events"
                + " partition=2 offset=9223372036854775807 payload_size=2147483647");
    }
}
