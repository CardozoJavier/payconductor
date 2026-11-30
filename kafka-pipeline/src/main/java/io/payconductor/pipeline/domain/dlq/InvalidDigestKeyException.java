package io.payconductor.pipeline.domain.dlq;

import java.util.Objects;

/**
 * The configured digest key can't be used, so the service must not start.
 *
 * <p>The message names the setting and what it requires, never the supplied value. There is
 * deliberately no constructor that takes a cause: the JDK's base64 decoder reports the offending
 * character in its message, and chaining it would put part of the key in the stack trace.
 */
public class InvalidDigestKeyException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    /** Why the configured key was rejected. */
    public enum Reason {
        /** Not set, empty, or only whitespace. */
        MISSING,
        /** Not standard (RFC 4648) base64, including whitespace or line breaks inside the value. */
        NOT_BASE64,
        /** Decodes to fewer than the minimum number of key bytes. */
        TOO_SHORT
    }

    private final Reason reason;

    public InvalidDigestKeyException(Reason reason, String message) {
        super(message);
        this.reason = Objects.requireNonNull(reason, "reason");
    }

    public Reason reason() {
        return reason;
    }
}
