package io.payconductor.pipeline.domain.dlq;

/**
 * A JCA failure while preparing or computing a payload digest.
 *
 * <p>Messages are fixed text. They never carry payload bytes or key material, so the exception can
 * be logged and propagated as is.
 */
public class PayloadDigestException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    public PayloadDigestException(String message, Throwable cause) {
        super(message, cause);
    }
}
