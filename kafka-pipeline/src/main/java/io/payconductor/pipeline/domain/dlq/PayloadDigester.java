package io.payconductor.pipeline.domain.dlq;

import io.payconductor.pipeline.domain.dlq.InvalidDigestKeyException.Reason;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Arrays;
import java.util.Base64;
import java.util.HexFormat;
import java.util.Objects;
import javax.crypto.Mac;
import javax.crypto.SecretKey;
import javax.crypto.spec.SecretKeySpec;

/**
 * Identifies a DLQ payload in logs by a keyed digest, so operators can match a log line to the exact
 * record bytes without the bytes ever being written out.
 *
 * <p>The digest is HMAC-SHA-256 over the value bytes, as 64 lowercase hex characters. The key
 * fingerprint, the first 8 lowercase hex characters of the SHA-256 of the decoded key, tells which
 * key produced a digest, so digests from before and after a rotation can't be confused.
 *
 * <p>Immutable and thread-safe: {@link Mac} isn't thread-safe, so every {@link #digestHex} call
 * creates its own.
 */
public final class PayloadDigester {

    private static final String HMAC_ALGORITHM = "HmacSHA256";
    private static final String FINGERPRINT_ALGORITHM = "SHA-256";
    private static final int FINGERPRINT_HEX_LENGTH = 8;
    private static final int MIN_KEY_BYTES = 32;
    private static final HexFormat HEX = HexFormat.of();

    private final SecretKey key;
    private final String keyFingerprint;

    private PayloadDigester(SecretKey key, String keyFingerprint) {
        this.key = key;
        this.keyFingerprint = keyFingerprint;
    }

    /**
     * Builds a digester from the configured base64 key.
     *
     * <p>The value is stripped of surrounding whitespace, then rejected, in this order, if it is
     * missing or blank, isn't standard base64 (whitespace or a line break inside it included), or
     * decodes to fewer than 32 bytes. Each rejection message names the setting and what it needs,
     * never the value.
     *
     * <p>Fails fast if the JVM lacks SHA-256 or HmacSHA256, so a broken runtime is caught at startup
     * rather than on the first DLQ record. The decoded key bytes are zero-filled before returning;
     * only the {@link SecretKeySpec}'s own copy is kept.
     *
     * @param settingLabel the operator-facing name of the setting, for error messages
     * @param configured the base64 (RFC 4648) encoding of at least 32 key bytes; may be null
     * @throws InvalidDigestKeyException if {@code configured} is missing, not base64 or too short
     * @throws PayloadDigestException if SHA-256 or HmacSHA256 is unavailable
     */
    public static PayloadDigester fromBase64Key(String settingLabel, String configured) {
        byte[] decoded = decodeKey(settingLabel, configured);
        try {
            SecretKey key = new SecretKeySpec(decoded, HMAC_ALGORITHM);
            String fingerprint = fingerprintOf(decoded);
            Mac.getInstance(HMAC_ALGORITHM);
            return new PayloadDigester(key, fingerprint);
        } catch (NoSuchAlgorithmException e) {
            throw new PayloadDigestException("HMAC-SHA-256 or SHA-256 unavailable in this JVM", e);
        } finally {
            Arrays.fill(decoded, (byte) 0);
        }
    }

    /**
     * Computes the HMAC-SHA-256 of {@code value}.
     *
     * <p>{@code null} is rejected: {@link Mac#doFinal(byte[])} would otherwise treat it as zero
     * bytes, and a tombstone would get the digest of an empty value.
     *
     * @param value the exact record value bytes; callers handle tombstones before calling
     * @return 64 lowercase hex characters
     * @throws NullPointerException if {@code value} is null
     * @throws PayloadDigestException if the JCA can't create or initialise the {@link Mac}
     */
    public String digestHex(byte[] value) {
        Objects.requireNonNull(value, "value");
        Mac mac;
        try {
            mac = Mac.getInstance(HMAC_ALGORITHM);
            mac.init(key);
        } catch (GeneralSecurityException e) {
            throw new PayloadDigestException("HMAC-SHA-256 computation failed", e);
        }
        return HEX.formatHex(mac.doFinal(value));
    }

    /** The first 8 lowercase hex characters of the SHA-256 of the decoded key bytes. */
    public String keyFingerprint() {
        return keyFingerprint;
    }

    /** Exposes only the fingerprint, never key material. */
    @Override
    public String toString() {
        return "PayloadDigester[keyFingerprint=" + keyFingerprint + "]";
    }

    private static byte[] decodeKey(String settingLabel, String configured) {
        String value = configured == null ? "" : configured.strip();
        if (value.isEmpty()) {
            throw new InvalidDigestKeyException(Reason.MISSING, settingLabel
                    + " is required: set it to the base64 encoding of at least " + MIN_KEY_BYTES
                    + " random bytes");
        }
        byte[] decoded;
        try {
            decoded = Base64.getDecoder().decode(value);
        } catch (IllegalArgumentException notBase64) {
            // Not chained: the decoder's message quotes the offending character of the key.
            throw new InvalidDigestKeyException(Reason.NOT_BASE64,
                    settingLabel + " must be standard base64 (RFC 4648)");
        }
        if (decoded.length < MIN_KEY_BYTES) {
            Arrays.fill(decoded, (byte) 0);
            throw new InvalidDigestKeyException(Reason.TOO_SHORT,
                    settingLabel + " must decode to at least " + MIN_KEY_BYTES + " bytes");
        }
        return decoded;
    }

    private static String fingerprintOf(byte[] keyBytes) throws NoSuchAlgorithmException {
        byte[] hash = MessageDigest.getInstance(FINGERPRINT_ALGORITHM).digest(keyBytes);
        return HEX.formatHex(hash).substring(0, FINGERPRINT_HEX_LENGTH);
    }
}
