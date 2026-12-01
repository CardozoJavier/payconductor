package io.payconductor.projection.infrastructure.consumer;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import org.jboss.logmanager.formatters.PatternFormatter;

/**
 * Captures every record the root logger receives while it is open: a {@code java.util.logging}
 * handler at {@link Level#ALL}, attached by {@link #start()} and removed by {@link #close()}. Open
 * one per test method, around the records the method produces.
 *
 * <p>The failsafe binding makes JBoss LogManager the JVM's JUL manager, so the root logger is
 * Quarkus's own. The capture therefore sees what the service's console would print, at the levels
 * the service configures: the application's loggers and the frameworks'.
 *
 * <p>Each record is rendered with {@code %s%e}: its formatted message followed by any exception and
 * stack trace, the parts of a log line that can carry record content. The record's {@link Level}
 * object is kept, not only its name, because JBoss and JUL name the same severity differently
 * ({@code WARN} and {@code WARNING}). Compare severities by {@link Level#intValue()}.
 */
final class LogCapture extends Handler implements AutoCloseable {

    /**
     * One captured record.
     *
     * @param level the record's level
     * @param loggerName the name of the logger that wrote it, or null for an anonymous logger
     * @param text the formatted message, followed by any exception and its stack trace
     */
    record Entry(Level level, String loggerName, String text) {}

    private static final String ROOT_LOGGER = "";

    private final PatternFormatter format = new PatternFormatter("%s%e");
    private final List<Entry> entries = new CopyOnWriteArrayList<>();

    private LogCapture() {
        setLevel(Level.ALL);
    }

    /** Attaches a new capture to the root logger. */
    static LogCapture start() {
        LogCapture capture = new LogCapture();
        Logger.getLogger(ROOT_LOGGER).addHandler(capture);
        return capture;
    }

    @Override
    public void publish(LogRecord record) {
        if (isLoggable(record)) {
            entries.add(new Entry(
                    record.getLevel(), record.getLoggerName(), format.format(record)));
        }
    }

    /** The records captured so far, in the order they were published. */
    List<Entry> entries() {
        return List.copyOf(entries);
    }

    @Override
    public void flush() {
        // Entries are held in memory, so there is nothing to flush.
    }

    /** Detaches the capture from the root logger. The entries captured so far stay readable. */
    @Override
    public void close() {
        Logger.getLogger(ROOT_LOGGER).removeHandler(this);
    }
}
