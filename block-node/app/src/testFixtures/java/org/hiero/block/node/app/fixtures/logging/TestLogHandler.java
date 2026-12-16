// SPDX-License-Identifier: Apache-2.0
package org.hiero.block.node.app.fixtures.logging;

import java.util.ArrayList;
import java.util.List;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;

/**
 * Minimal JUL handler to capture log messages during testing.
 */
public class TestLogHandler extends Handler {
    private final List<String> messages = new ArrayList<>();
    private final List<Level> levels = new ArrayList<>();
    private final List<Throwable> thrownExceptions = new ArrayList<>();

    @Override
    public void publish(LogRecord record) {
        messages.add(record.getMessage());
        levels.add(record.getLevel());
        if (record.getThrown() != null) {
            thrownExceptions.add(record.getThrown());
        }
    }

    @Override
    public void flush() {
        // no-op
    }

    @Override
    public void close() throws SecurityException {
        // no-op
    }

    public int countContaining(final String substring) {
        return (int) messages.stream()
                .filter(msg -> msg != null && msg.contains(substring))
                .count();
    }

    /**
     * Counts the captured records logged at exactly the given level whose message contains the substring.
     */
    public int countContaining(final Level level, final String substring) {
        int count = 0;
        for (int index = 0; index < messages.size(); index++) {
            final String message = messages.get(index);
            if (level.equals(levels.get(index)) && message != null && message.contains(substring)) {
                count++;
            }
        }
        return count;
    }

    /**
     * Returns every {@link Throwable} attached to a captured log record (via
     * {@link LogRecord#getThrown()}), in the order the records were published.
     */
    public List<Throwable> thrownExceptions() {
        return List.copyOf(thrownExceptions);
    }
}
