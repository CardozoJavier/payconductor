package io.payconductor.pipeline.domain.dlq;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;
import static org.assertj.core.api.Assertions.entry;
import static org.assertj.core.api.Assertions.fail;

import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.SequencedMap;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import org.junit.jupiter.api.Test;

class DlqLogEventTest {

    private static final String TOPIC = "payment.events.dlq";
    private static final String UUID_KEY = "6f1c2f0e-6a8e-4c43-9d55-0d6c3d1b9a21";
    private static final String MESSAGE_PREFIX = "DLQ message received ";
    private static final List<String> FIELD_NAMES = List.of(
            "dlq_topic",
            "dlq_partition",
            "dlq_offset",
            "dlq_record_key",
            "dlq_payload_size",
            "dlq_payload_digest",
            "dlq_digest_key_fingerprint");

    private static final SecureRandom RANDOM = new SecureRandom();

    // JUnit creates a fresh instance per test, so every test digests under its own random key.
    private final byte[] digestKey = randomKey();
    private final PayloadDigester digester = PayloadDigester.fromBase64Key(
            "payconductor.kafka.dlq-digest-key (env PAYCONDUCTOR_DLQ_DIGEST_KEY)",
            Base64.getEncoder().encodeToString(digestKey));

    // ---- of(): identity fields, markers and string values -------------------------------------

    @Test
    void should_carry_every_field_as_a_string_in_contract_order_when_record_has_key_and_value()
            throws Exception {
        byte[] value = {(byte) 0xC3, (byte) 0x28, (byte) 0xFF, (byte) 0xFE, 0x00, 0x7B, 0x7D};

        DlqLogEvent event = DlqLogEvent.of(TOPIC, 3, 9_000_000_000L, UUID_KEY, value, digester);

        assertThat(event.fields()).containsExactly(
                entry("dlq_topic", TOPIC),
                entry("dlq_partition", "3"),
                entry("dlq_offset", "9000000000"),
                entry("dlq_record_key", UUID_KEY),
                entry("dlq_payload_size", "7"),
                entry("dlq_payload_digest", independentHmacHex(digestKey, value)),
                entry("dlq_digest_key_fingerprint", independentFingerprint(digestKey)));
    }

    @Test
    void should_report_byte_length_not_character_count_when_value_is_multibyte_utf8() {
        // e-acute and the euro sign: 2 characters, but 5 UTF-8 bytes (C3 A9, E2 82 AC).
        byte[] value = "\u00E9\u20AC".getBytes(StandardCharsets.UTF_8);

        DlqLogEvent event = DlqLogEvent.of(TOPIC, 0, 1L, UUID_KEY, value, digester);

        assertThat(event.fields()).containsEntry("dlq_payload_size", "5");
    }

    @Test
    void should_mark_key_absent_when_record_key_is_null() {
        DlqLogEvent event = DlqLogEvent.of(TOPIC, 0, 1L, null, new byte[] {1}, digester);

        assertThat(event.fields()).containsEntry("dlq_record_key", "<absent>");
    }

    @Test
    void should_mark_size_and_digest_null_when_value_is_a_tombstone() {
        DlqLogEvent event = DlqLogEvent.of(TOPIC, 0, 1L, UUID_KEY, null, digester);

        assertThat(event.fields())
                .containsEntry("dlq_payload_size", "<null>")
                .containsEntry("dlq_payload_digest", "<null>")
                .containsEntry("dlq_record_key", UUID_KEY);
    }

    @Test
    void should_log_zero_size_and_hmac_of_zero_bytes_when_value_is_empty() throws Exception {
        DlqLogEvent event = DlqLogEvent.of(TOPIC, 0, 1L, UUID_KEY, new byte[0], digester);

        assertThat(event.fields())
                .containsEntry("dlq_payload_size", "0")
                .containsEntry("dlq_payload_digest", independentHmacHex(digestKey, new byte[0]));
    }

    @Test
    void should_reject_modification_when_fields_are_mutated() {
        SequencedMap<String, String> fields =
                DlqLogEvent.of(TOPIC, 0, 1L, UUID_KEY, new byte[] {1}, digester).fields();

        assertThatExceptionOfType(UnsupportedOperationException.class)
                .isThrownBy(() -> fields.put("dlq_record_key", "forged"));
        assertThatExceptionOfType(UnsupportedOperationException.class)
                .isThrownBy(() -> fields.putFirst("dlq_extra", "forged"));
        assertThatExceptionOfType(UnsupportedOperationException.class)
                .isThrownBy(() -> fields.remove("dlq_payload_digest"));
    }

    // ---- neutralise(): escaping rules ---------------------------------------------------------

    @Test
    void should_pass_key_unchanged_when_it_is_a_uuid() {
        assertThat(DlqLogEvent.neutralise(UUID_KEY)).isEqualTo(UUID_KEY);
    }

    @Test
    void should_pass_key_unchanged_when_it_holds_spaces_letters_and_supplementary_symbols() {
        // Latin with an accent, Cyrillic, an emoji as a valid surrogate pair, and printable ASCII.
        String key = "caf\u00E9 \u043A\u043B\u044E\u0447 \uD83D\uDE00 > =";

        assertThat(DlqLogEvent.neutralise(key)).isEqualTo(key);
    }

    @Test
    void should_double_the_backslash_when_key_contains_a_backslash() {
        assertThat(DlqLogEvent.neutralise("a\\b")).isEqualTo("a\\\\b");
    }

    @Test
    void should_prefix_a_backslash_when_key_contains_a_double_quote() {
        assertThat(DlqLogEvent.neutralise("a\"b")).isEqualTo("a\\\"b");
    }

    @Test
    void should_write_six_character_unicode_escape_when_key_contains_less_than() {
        assertThat(DlqLogEvent.neutralise("a<b")).isEqualTo("a\\u003cb");
    }

    @Test
    void should_write_unicode_escapes_when_key_contains_c0_c1_and_delete_controls() {
        String key = "\u0000\u0001\u001f\u007f\u0085\u009b";

        assertThat(DlqLogEvent.neutralise(key))
                .isEqualTo("\\u0000\\u0001\\u001f\\u007f\\u0085\\u009b");
    }

    @Test
    void should_write_unicode_escapes_when_key_contains_format_characters() {
        // zero-width space, right-to-left override, byte order mark, soft hyphen
        String key = "\u200B\u202E\uFEFF\u00AD";

        assertThat(DlqLogEvent.neutralise(key)).isEqualTo("\\u200b\\u202e\\ufeff\\u00ad");
    }

    @Test
    void should_write_unicode_escapes_when_key_contains_line_and_paragraph_separators() {
        assertThat(DlqLogEvent.neutralise("a\u2028b\u2029c")).isEqualTo("a\\u2028b\\u2029c");
    }

    @Test
    void should_escape_each_utf16_unit_when_format_code_point_is_supplementary() {
        // U+E0001 LANGUAGE TAG is a FORMAT code point outside the BMP: two UTF-16 units.
        assertThat(DlqLogEvent.neutralise("a\uDB40\uDC01b")).isEqualTo("a\\udb40\\udc01b");
    }

    @Test
    void should_write_unicode_escapes_when_key_contains_lone_surrogates() {
        assertThat(DlqLogEvent.neutralise("a\uD83Db\uDE00c")).isEqualTo("a\\ud83db\\ude00c");
    }

    // ---- message(): rendering -----------------------------------------------------------------

    @Test
    void should_render_prefix_and_seven_pairs_with_quoted_key_when_formatting_message()
            throws Exception {
        byte[] value = "{\"amount\":100}".getBytes(StandardCharsets.UTF_8);

        DlqLogEvent event = DlqLogEvent.of(TOPIC, 0, 42L, UUID_KEY, value, digester);

        assertThat(event.message()).isEqualTo("DLQ message received"
                + " dlq_topic=payment.events.dlq"
                + " dlq_partition=0"
                + " dlq_offset=42"
                + " dlq_record_key=\"6f1c2f0e-6a8e-4c43-9d55-0d6c3d1b9a21\""
                + " dlq_payload_size=14"
                + " dlq_payload_digest=" + independentHmacHex(digestKey, value)
                + " dlq_digest_key_fingerprint=" + independentFingerprint(digestKey));
    }

    @Test
    void should_render_the_markers_when_key_and_value_are_null() {
        DlqLogEvent event = DlqLogEvent.of(TOPIC, 2, 5L, null, null, digester);

        Map<String, String> pairs = asMap(parsePairs(event.message()));

        assertThat(pairs)
                .containsEntry("dlq_record_key", "<absent>")
                .containsEntry("dlq_payload_size", "<null>")
                .containsEntry("dlq_payload_digest", "<null>");
    }

    // ---- pinning tests (research R7) ----------------------------------------------------------

    @Test
    void should_not_render_as_the_absent_marker_when_key_is_literally_the_absent_marker() {
        DlqLogEvent literal = DlqLogEvent.of(TOPIC, 0, 1L, "<absent>", new byte[] {1}, digester);
        DlqLogEvent absent = DlqLogEvent.of(TOPIC, 0, 1L, null, new byte[] {1}, digester);

        assertThat(literal.fields().get("dlq_record_key"))
                .isEqualTo("\\u003cabsent>")
                .isNotEqualTo(absent.fields().get("dlq_record_key"));
        assertThat(asMap(parsePairs(literal.message())))
                .containsEntry("dlq_record_key", "\\u003cabsent>");
    }

    @Test
    void should_keep_exactly_seven_pairs_and_the_real_digest_when_key_forges_pairs()
            throws Exception {
        byte[] value = {10, 20, 30};
        String forgingKey = "x\" dlq_payload_digest=00 dlq_record_key=\"y";

        DlqLogEvent event = DlqLogEvent.of(TOPIC, 0, 7L, forgingKey, value, digester);
        List<Map.Entry<String, String>> pairs = parsePairs(event.message());

        assertThat(pairs).extracting(Map.Entry::getKey).containsExactlyElementsOf(FIELD_NAMES);
        assertThat(asMap(pairs))
                .containsEntry("dlq_payload_digest", independentHmacHex(digestKey, value))
                .containsEntry("dlq_record_key", "x\\\" dlq_payload_digest=00 dlq_record_key=\\\"y");
    }

    @Test
    void should_keep_exactly_seven_pairs_when_forging_key_carries_its_own_backslashes()
            throws Exception {
        // Without escaping '\', the key's own backslash would cancel the quote's escape.
        byte[] value = {10, 20, 30};
        String forgingKey = "x\\\" dlq_payload_digest=00 dlq_record_key=\\\"y";

        DlqLogEvent event = DlqLogEvent.of(TOPIC, 0, 7L, forgingKey, value, digester);
        List<Map.Entry<String, String>> pairs = parsePairs(event.message());

        assertThat(pairs).extracting(Map.Entry::getKey).containsExactlyElementsOf(FIELD_NAMES);
        assertThat(asMap(pairs))
                .containsEntry("dlq_payload_digest", independentHmacHex(digestKey, value));
    }

    @Test
    void should_produce_no_line_break_and_no_raw_control_when_key_holds_breaks_and_controls() {
        // CR, LF, NEL, LINE SEPARATOR, PARAGRAPH SEPARATOR, TAB, NUL, RIGHT-TO-LEFT OVERRIDE
        String key = "a\r\nFORGED\u0085b\u2028c\u2029d\te\u0000f\u202Eg";

        DlqLogEvent event = DlqLogEvent.of(TOPIC, 0, 1L, key, new byte[] {1}, digester);

        assertThat(event.fields().get("dlq_record_key")).isEqualTo(
                "a\\u000d\\u000aFORGED\\u0085b\\u2028c\\u2029d\\u0009e\\u0000f\\u202eg");
        for (String rendered : List.of(event.message(), event.fields().get("dlq_record_key"))) {
            assertThat(rendered).doesNotContain(
                    "\r", "\n", "\u0085", "\u2028", "\u2029", "\t", "\u0000", "\u202E");
        }
        assertThat(parsePairs(event.message()))
                .extracting(Map.Entry::getKey)
                .containsExactlyElementsOf(FIELD_NAMES);
    }

    // ---- helpers ------------------------------------------------------------------------------

    /**
     * Reads {@code message()} back as an operator's log parser would: the fixed prefix, then
     * {@code name=value} pairs separated by single spaces, where a value that opens with a double
     * quote runs to the next unescaped double quote. Quoted values are returned as written, escapes
     * included, so they compare directly with {@code fields()}.
     */
    private static List<Map.Entry<String, String>> parsePairs(String message) {
        assertThat(message).startsWith(MESSAGE_PREFIX);
        List<Map.Entry<String, String>> pairs = new ArrayList<>();
        int i = MESSAGE_PREFIX.length();
        while (i < message.length()) {
            int equals = message.indexOf('=', i);
            if (equals < 0) {
                fail("no '=' after position %d in: %s", i, message);
            }
            String name = message.substring(i, equals);
            assertThat(name).as("pair name").matches("[a-z_]+");
            i = equals + 1;
            StringBuilder value = new StringBuilder();
            if (i < message.length() && message.charAt(i) == '"') {
                i++;
                while (true) {
                    if (i >= message.length()) {
                        fail("unterminated quoted value for %s in: %s", name, message);
                    }
                    char c = message.charAt(i);
                    if (c == '"') {
                        i++;
                        break;
                    }
                    if (c == '\\') {
                        if (i + 1 >= message.length()) {
                            fail("dangling escape for %s in: %s", name, message);
                        }
                        value.append(c);
                        i++;
                        c = message.charAt(i);
                    }
                    value.append(c);
                    i++;
                }
            } else {
                while (i < message.length() && message.charAt(i) != ' ') {
                    value.append(message.charAt(i));
                    i++;
                }
            }
            pairs.add(Map.entry(name, value.toString()));
            if (i < message.length()) {
                assertThat(message.charAt(i)).as("separator after %s", name).isEqualTo(' ');
                i++;
            }
        }
        return pairs;
    }

    private static Map<String, String> asMap(List<Map.Entry<String, String>> pairs) {
        Map<String, String> map = new LinkedHashMap<>();
        pairs.forEach(pair -> map.put(pair.getKey(), pair.getValue()));
        return map;
    }

    private static byte[] randomKey() {
        byte[] key = new byte[32];
        RANDOM.nextBytes(key);
        return key;
    }

    /** Zero-padded lowercase hex through BigInteger, independent of the formatter under test. */
    private static String hex(byte[] bytes) {
        return String.format("%0" + (bytes.length * 2) + "x", new BigInteger(1, bytes));
    }

    private static String independentHmacHex(byte[] key, byte[] value) throws GeneralSecurityException {
        Mac mac = Mac.getInstance("HmacSHA256");
        mac.init(new SecretKeySpec(key, "HmacSHA256"));
        return hex(mac.doFinal(value));
    }

    private static String independentFingerprint(byte[] key) throws GeneralSecurityException {
        return hex(MessageDigest.getInstance("SHA-256").digest(key)).substring(0, 8);
    }
}
