// SPDX-License-Identifier: Apache-2.0
package org.hiero.block.server.messaging;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.hiero.block.node.messaging.MessagingConfig;
import org.hiero.block.node.messaging.MessagingWaitStrategy;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Tests for {@link MessagingConfig}.
 */
class MessagingConfigTest {
    /**
     * This test aims to assert that the block notification queue holds 1024 notifications when nothing else is
     * configured. Notifications are small, so a big queue costs little memory.
     */
    @Test
    @DisplayName("The block notification queue size defaults to 1024")
    void blockNotificationQueueSizeDefaultsTo1024() {
        final MessagingConfig config = TestConfig.getConfig().getConfigData(MessagingConfig.class);
        assertEquals(1024, config.blockNotificationQueueSize());
    }

    /**
     * This test aims to assert that the unvalidated block queue holds 8 blocks when nothing else is configured.
     */
    @Test
    @DisplayName("The unvalidated block queue size defaults to 8")
    void unvalidatedBlockQueueSizeDefaultsTo8() {
        final MessagingConfig config = TestConfig.getConfig().getConfigData(MessagingConfig.class);
        assertEquals(8, config.unvalidatedBlockQueueSize());
    }

    /**
     * This test aims to assert that an unvalidated block queue size that is not a positive power of two is rejected
     * when the configuration is created, because the ring buffer behind the queue only takes power of two sizes.
     *
     * @param queueSize the rejected queue size
     */
    @ParameterizedTest
    @ValueSource(ints = {0, -32, 6, 33})
    @DisplayName("The unvalidated block queue size must be a positive power of two")
    void unvalidatedBlockQueueSizeMustBeAPositivePowerOfTwo(final int queueSize) {
        assertThrows(
                IllegalArgumentException.class,
                () -> new MessagingConfig(512, 32, queueSize, 32, MessagingWaitStrategy.BLOCKING, 1_000L));
    }

    /**
     * This test aims to assert that the verified block queue holds 8 blocks when nothing else is configured.
     */
    @Test
    @DisplayName("The verified block queue size defaults to 8")
    void verifiedBlockQueueSizeDefaultsTo8() {
        final MessagingConfig config = TestConfig.getConfig().getConfigData(MessagingConfig.class);
        assertEquals(8, config.verifiedBlockQueueSize());
    }

    /**
     * This test aims to assert that a verified block queue size that is not a positive power of two is rejected
     * when the configuration is created, because the ring buffer behind the queue only takes power of two sizes.
     *
     * @param queueSize the rejected queue size
     */
    @ParameterizedTest
    @ValueSource(ints = {0, -32, 6, 33})
    @DisplayName("The verified block queue size must be a positive power of two")
    void verifiedBlockQueueSizeMustBeAPositivePowerOfTwo(final int queueSize) {
        assertThrows(
                IllegalArgumentException.class,
                () -> new MessagingConfig(512, 32, 32, queueSize, MessagingWaitStrategy.BLOCKING, 1_000L));
    }
}
