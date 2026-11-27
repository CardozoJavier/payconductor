package io.payconductor.pipeline.domain.dlq;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;
import static org.assertj.core.api.Assertions.assertThatNullPointerException;
import static org.junit.jupiter.api.Named.named;

import io.payconductor.pipeline.domain.dlq.InvalidDigestKeyException.Reason;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.List;
import java.util.stream.Stream;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import org.junit.jupiter.api.Named;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

class PayloadDigesterTest {

    private static final String LABEL =
            "payconductor.kafka.dlq-digest-key (env PAYCONDUCTOR_DLQ_DIGEST_KEY)";

    /**
     * The fixed text of the three rejection messages in contracts/configuration.md. A piece of the
     * supplied value that also occurs here, such as "base" in {@code not-base64-…}, can't tell an
     * echo from the wording, so the echo check skips it.
     */
    private static final String CONTRACT_WORDING = LABEL
            + " is required: set it to the base64 encoding of at least 32 random bytes"
            + " must be standard base64 (RFC 4648)"
            + " must decode to at least 32 bytes";

    private static final int ECHO_PIECE = 4;

    private static final String ALPHANUMERICS =
            "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789";

    private static final SecureRandom RANDOM = new SecureRandom();

    /** RFC 4231 test cases 6 and 7 share this key: 131 bytes of 0xaa. */
    private static final byte[] RFC4231_LARGE_KEY = filled(131, (byte) 0xaa);

    @Test
    void should_match_rfc4231_published_output_when_digesting_test_case_6() {
        PayloadDigester digester = PayloadDigester.fromBase64Key(LABEL, base64(RFC4231_LARGE_KEY));
        byte[] data = "Test Using Larger Than Block-Size Key - Hash Key First"
                .getBytes(StandardCharsets.US_ASCII);

        assertThat(digester.digestHex(data))
                .isEqualTo("60e431591ee0b67f0d8a26aacbf5b77f8e0bc6213728c5140546040f0ee37f54");
    }

    @Test
    void should_match_rfc4231_published_output_when_digesting_test_case_7() {
        PayloadDigester digester = PayloadDigester.fromBase64Key(LABEL, base64(RFC4231_LARGE_KEY));
        byte[] data = ("This is a test using a larger than block-size key and a larger than"
                + " block-size data. The key needs to be hashed before being used by the HMAC algorithm.")
                .getBytes(StandardCharsets.US_ASCII);

        assertThat(digester.digestHex(data))
                .isEqualTo("9b09ffa71b942fcb27635fbcd5b0e944bfdc63644f0713938a7f51535c3a35e2");
    }

    @Test
    void should_equal_independent_hmac_when_value_is_empty() throws Exception {
        byte[] key = randomKey(32);
        PayloadDigester digester = PayloadDigester.fromBase64Key(LABEL, base64(key));

        assertThat(digester.digestHex(new byte[0])).isEqualTo(independentHmacHex(key, new byte[0]));
    }

    @Test
    void should_equal_independent_hmac_when_value_is_not_utf8() throws Exception {
        byte[] key = randomKey(32);
        PayloadDigester digester = PayloadDigester.fromBase64Key(LABEL, base64(key));
        byte[] value = {(byte) 0xC3, (byte) 0x28, (byte) 0xFF, (byte) 0xFE};

        assertThat(digester.digestHex(value)).isEqualTo(independentHmacHex(key, value));
    }

    @Test
    void should_equal_independent_hmac_when_value_is_one_mebibyte() throws Exception {
        byte[] key = randomKey(32);
        PayloadDigester digester = PayloadDigester.fromBase64Key(LABEL, base64(key));
        byte[] value = new byte[1024 * 1024];
        RANDOM.nextBytes(value);

        assertThat(digester.digestHex(value)).isEqualTo(independentHmacHex(key, value));
    }

    @Test
    void should_give_identical_digests_when_bytes_are_identical() {
        PayloadDigester digester = PayloadDigester.fromBase64Key(LABEL, base64(randomKey(32)));
        byte[] first = new byte[512];
        RANDOM.nextBytes(first);
        byte[] second = Arrays.copyOf(first, first.length);

        assertThat(digester.digestHex(second)).isEqualTo(digester.digestHex(first));
    }

    @Test
    void should_reject_value_when_it_is_null() {
        PayloadDigester digester = PayloadDigester.fromBase64Key(LABEL, base64(randomKey(32)));

        // A null value must not silently digest as the empty value: tombstones are the caller's case.
        assertThatNullPointerException().isThrownBy(() -> digester.digestHex(null));
    }

    @Test
    void should_equal_independent_sha256_prefix_when_computing_key_fingerprint() throws Exception {
        byte[] key = randomKey(32);
        PayloadDigester digester = PayloadDigester.fromBase64Key(LABEL, base64(key));

        assertThat(digester.keyFingerprint()).isEqualTo(independentFingerprint(key));
    }

    @Test
    void should_give_same_fingerprint_when_two_instances_share_a_key() {
        String configured = base64(randomKey(32));

        PayloadDigester first = PayloadDigester.fromBase64Key(LABEL, configured);
        PayloadDigester second = PayloadDigester.fromBase64Key(LABEL, configured);

        assertThat(second.keyFingerprint()).isEqualTo(first.keyFingerprint());
    }

    @Test
    void should_give_different_fingerprints_when_keys_differ() {
        PayloadDigester first = PayloadDigester.fromBase64Key(LABEL, base64(randomKey(32)));
        PayloadDigester second = PayloadDigester.fromBase64Key(LABEL, base64(randomKey(32)));

        assertThat(second.keyFingerprint()).isNotEqualTo(first.keyFingerprint());
    }

    @Test
    void should_expose_only_the_fingerprint_when_rendered_as_string() throws Exception {
        byte[] key = randomKey(32);
        String configured = base64(key);
        PayloadDigester digester = PayloadDigester.fromBase64Key(LABEL, configured);

        String rendered = digester.toString();

        assertThat(rendered)
                .isEqualTo("PayloadDigester[keyFingerprint=" + independentFingerprint(key) + "]");
        assertThat(rendered)
                .doesNotContain(configured)
                .doesNotContainIgnoringCase(hex(key));
    }

    @ParameterizedTest
    @MethodSource("missingKeys")
    void should_reject_key_as_missing_when_it_is_null_or_blank(String configured) {
        assertRejected(configured, Reason.MISSING, "base64");
    }

    @ParameterizedTest
    @MethodSource("nonBase64Keys")
    void should_reject_key_as_not_base64_when_the_strict_decoder_refuses_it(String configured) {
        assertRejected(configured, Reason.NOT_BASE64, "base64");
    }

    @Test
    void should_reject_key_as_too_short_when_it_decodes_to_31_bytes() {
        assertRejected(base64(randomKey(31)), Reason.TOO_SHORT, "32 bytes");
    }

    @ParameterizedTest
    @MethodSource("surroundingWhitespace")
    void should_give_the_bare_key_fingerprint_when_key_has_surrounding_whitespace(String layout)
            throws Exception {
        byte[] key = randomKey(32);

        PayloadDigester digester = PayloadDigester.fromBase64Key(LABEL, layout.formatted(base64(key)));

        assertThat(digester.keyFingerprint()).isEqualTo(independentFingerprint(key));
    }

    static Stream<Named<String>> missingKeys() {
        return Stream.of(
                named("null", null),
                named("empty", ""),
                named("three spaces", "   "),
                named("lone newline", "\n"));
    }

    static Stream<Named<String>> nonBase64Keys() {
        String valid = base64(randomKey(32));
        int middle = valid.length() / 2;
        return Stream.of(
                named("not-base64-<random>", "not-base64-" + randomAlphanumeric(24)),
                named("valid key with an inner space",
                        valid.substring(0, middle) + " " + valid.substring(middle)),
                named("valid key with an inner line break",
                        valid.substring(0, middle) + "\n" + valid.substring(middle)));
    }

    static Stream<Named<String>> surroundingWhitespace() {
        return Stream.of(
                named("surrounding space", " %s "),
                named("trailing newline", "%s\n"));
    }

    /**
     * Asserts the rejection's reason, that its message names the setting and what it needs, that it
     * chains no cause (the JDK decoder's own message quotes a key character), and that it quotes no
     * 4-character piece of the supplied value.
     */
    private static void assertRejected(String configured, Reason reason, String requirement) {
        assertThatExceptionOfType(InvalidDigestKeyException.class)
                .isThrownBy(() -> PayloadDigester.fromBase64Key(LABEL, configured))
                .withNoCause()
                .satisfies(rejection -> {
                    assertThat(rejection.reason()).isEqualTo(reason);
                    assertThat(rejection.getMessage()).contains(LABEL).contains(requirement);
                    assertThat(echoedPieces(rejection.getMessage(), configured))
                            .as("offsets of 4-character pieces of the supplied value in the message")
                            .isEmpty();
                });
    }

    /** Where the value's 4-character pieces found in {@code message} start, contract wording aside. */
    private static List<Integer> echoedPieces(String message, String configured) {
        List<Integer> echoed = new ArrayList<>();
        if (configured == null) {
            return echoed;
        }
        for (int i = 0; i + ECHO_PIECE <= configured.length(); i++) {
            String piece = configured.substring(i, i + ECHO_PIECE);
            if (message.contains(piece) && !CONTRACT_WORDING.contains(piece)) {
                echoed.add(i);
            }
        }
        return echoed;
    }

    private static String randomAlphanumeric(int length) {
        StringBuilder text = new StringBuilder(length);
        for (int i = 0; i < length; i++) {
            text.append(ALPHANUMERICS.charAt(RANDOM.nextInt(ALPHANUMERICS.length())));
        }
        return text.toString();
    }

    private static byte[] randomKey(int length) {
        byte[] key = new byte[length];
        RANDOM.nextBytes(key);
        return key;
    }

    private static byte[] filled(int length, byte value) {
        byte[] bytes = new byte[length];
        Arrays.fill(bytes, value);
        return bytes;
    }

    private static String base64(byte[] bytes) {
        return Base64.getEncoder().encodeToString(bytes);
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
