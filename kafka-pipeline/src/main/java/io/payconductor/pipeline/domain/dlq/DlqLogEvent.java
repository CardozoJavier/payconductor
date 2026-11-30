package io.payconductor.pipeline.domain.dlq;

import java.util.Collections;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.SequencedMap;

/**
 * The identity of one consumed DLQ record, as written to the DLQ alert line: its coordinates, its
 * key, the size and keyed digest of its value, and the fingerprint of the digest key. It never holds
 * value bytes, so neither {@link #fields()}, {@link #message()} nor {@link #toString()} can leak
 * payload content.
 *
 * <p>The record key is attacker-influenced (any producer to the source topic chooses it), so it is
 * stored already {@linkplain #neutralise neutralised}: it can't split the line, forge another
 * {@code name=value} pair, or collide with the {@link #ABSENT} and {@link #NULL_VALUE} markers.
 *
 * @param topic the topic the record was read from
 * @param partition the record's partition
 * @param offset the record's offset
 * @param recordKey the neutralised record key, or {@link #ABSENT}
 * @param payloadSize the value's byte length in decimal, or {@link #NULL_VALUE} for a tombstone
 * @param payloadDigest the value's HMAC-SHA-256 as lowercase hex, or {@link #NULL_VALUE}
 * @param digestKeyFingerprint the fingerprint of the key that produced {@code payloadDigest}
 */
public record DlqLogEvent(
        String topic,
        int partition,
        long offset,
        String recordKey,
        String payloadSize,
        String payloadDigest,
        String digestKeyFingerprint) {

    /** {@code recordKey} when the record has no key. No neutralised key can equal it. */
    public static final String ABSENT = "<absent>";

    /** {@code payloadSize} and {@code payloadDigest} when the record value is null (a tombstone). */
    public static final String NULL_VALUE = "<null>";

    private static final String MESSAGE_PREFIX = "DLQ message received";
    private static final String TOPIC_FIELD = "dlq_topic";
    private static final String PARTITION_FIELD = "dlq_partition";
    private static final String OFFSET_FIELD = "dlq_offset";
    private static final String RECORD_KEY_FIELD = "dlq_record_key";
    private static final String PAYLOAD_SIZE_FIELD = "dlq_payload_size";
    private static final String PAYLOAD_DIGEST_FIELD = "dlq_payload_digest";
    private static final String DIGEST_KEY_FINGERPRINT_FIELD = "dlq_digest_key_fingerprint";

    private static final HexFormat HEX = HexFormat.of();

    /**
     * Builds the event for one record, digesting {@code value} and dropping the bytes.
     *
     * @param key the record key as deserialised, or null
     * @param value the record value exactly as received from the broker, or null for a tombstone
     * @param digester computes the value's digest and supplies the key fingerprint
     */
    public static DlqLogEvent of(
            String topic,
            int partition,
            long offset,
            String key,
            byte[] value,
            PayloadDigester digester) {
        String recordKey = key == null ? ABSENT : neutralise(key);
        String payloadSize = value == null ? NULL_VALUE : Integer.toString(value.length);
        String payloadDigest = value == null ? NULL_VALUE : digester.digestHex(value);
        return new DlqLogEvent(topic, partition, offset, recordKey, payloadSize, payloadDigest,
                digester.keyFingerprint());
    }

    /**
     * Escapes {@code key} so it renders on one line, inside double quotes, without forging pairs.
     *
     * <p>Works code point by code point. A backslash becomes {@code \\} and a double quote becomes
     * {@code \"}. A less-than sign becomes the six characters <code>&#92;u003c</code>, so no key can
     * render as a {@code <marker>}. Lone surrogates and code points of type CONTROL, FORMAT,
     * LINE_SEPARATOR or PARAGRAPH_SEPARATOR become <code>&#92;uXXXX</code> in lowercase hex, one per
     * UTF-16 unit. That covers CR, LF, TAB, NUL, DEL, C1 controls such as NEL, U+2028, U+2029, bidi
     * overrides and zero-width characters. Every other code point, a UUID's included, passes through
     * unchanged. Nothing is dropped, so distinct keys stay distinct.
     */
    public static String neutralise(String key) {
        StringBuilder out = new StringBuilder(key.length());
        key.codePoints().forEach(codePoint -> appendNeutralised(out, codePoint));
        return out.toString();
    }

    /** The seven fields as strings, in alert-line order. The map is unmodifiable. */
    public SequencedMap<String, String> fields() {
        SequencedMap<String, String> fields = new LinkedHashMap<>();
        fields.put(TOPIC_FIELD, topic);
        fields.put(PARTITION_FIELD, Integer.toString(partition));
        fields.put(OFFSET_FIELD, Long.toString(offset));
        fields.put(RECORD_KEY_FIELD, recordKey);
        fields.put(PAYLOAD_SIZE_FIELD, payloadSize);
        fields.put(PAYLOAD_DIGEST_FIELD, payloadDigest);
        fields.put(DIGEST_KEY_FINGERPRINT_FIELD, digestKeyFingerprint);
        return Collections.unmodifiableSequencedMap(fields);
    }

    /**
     * {@code DLQ message received} followed by every field as {@code name=value}, space-separated,
     * in {@link #fields()} order, so plain-text log patterns show the full identity too.
     *
     * <p>Only the record key is quoted. {@link #neutralise} has already escaped every {@code "} and
     * backslash in it, so the quotes always delimit the whole key. Kafka limits topic names to
     * {@code [a-zA-Z0-9._-]} and the other values are generated here, so none needs quoting.
     */
    public String message() {
        StringBuilder message = new StringBuilder(MESSAGE_PREFIX);
        fields().forEach((name, value) -> {
            message.append(' ').append(name).append('=');
            if (RECORD_KEY_FIELD.equals(name)) {
                message.append('"').append(value).append('"');
            } else {
                message.append(value);
            }
        });
        return message.toString();
    }

    private static void appendNeutralised(StringBuilder out, int codePoint) {
        if (codePoint == '\\') {
            out.append("\\\\");
        } else if (codePoint == '"') {
            out.append("\\\"");
        } else if (codePoint == '<' || mustEscape(codePoint)) {
            for (char unit : Character.toChars(codePoint)) {
                out.append("\\u").append(HEX.toHexDigits(unit));
            }
        } else {
            out.appendCodePoint(codePoint);
        }
    }

    /**
     * {@link String#codePoints()} pairs valid surrogates into one supplementary code point, so a
     * SURROGATE type here is always a lone half.
     */
    private static boolean mustEscape(int codePoint) {
        return switch (Character.getType(codePoint)) {
            case Character.CONTROL,
                    Character.FORMAT,
                    Character.LINE_SEPARATOR,
                    Character.PARAGRAPH_SEPARATOR,
                    Character.SURROGATE -> true;
            default -> false;
        };
    }
}
