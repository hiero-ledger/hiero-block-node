// SPDX-License-Identifier: Apache-2.0
package org.hiero.block.node.messaging;

import com.swirlds.config.api.ConfigData;
import com.swirlds.config.api.ConfigProperty;
import java.util.Objects;
import org.hiero.block.common.utils.Preconditions;
import org.hiero.block.node.base.Loggable;

/**
 * Configuration for the messaging system.
 *
 * @param blockItemQueueSize The maximum number of messages that can be queued
 *     for processing. This is used to limit the number of block item batches
 *     that can be in messing queue at any time. Each batch is expected to be
 *     approximately 100 block items. The bigger the queue, the more memory is
 *     used but also the more flexibility of subscribers to be out of sync with
 *     each other. The queue size must be a power of two.
 * @param blockNotificationQueueSize The maximum number of block notifications
 *     that can be queued for processing. This is used to limit the number of
 *     block notifications that can be in the queue at any time. Notifications
 *     are small: whole blocks travel on the unvalidated and verified block
 *     queues instead. A big queue therefore costs little memory and lets the
 *     notification handlers fall behind for a while before senders have to
 *     wait. The queue size must be a power of two.
 * @param unvalidatedBlockQueueSize The maximum number of unvalidated blocks
 *     that can be queued for processing. Unvalidated blocks are whole blocks
 *     that are not verified yet and do not come from the live publisher, for
 *     example blocks fetched by backfill or downloaded from cloud storage.
 *     Each queued entry may keep a whole block in memory. When the queue is
 *     full, the senders of unvalidated blocks wait until there is room; the
 *     live publisher never waits on this queue. The queue size must be a power
 *     of two.
 * @param verifiedBlockQueueSize The maximum number of verified blocks that can
 *     be queued for processing. Verified blocks are whole blocks that passed
 *     verification, on their way to the plugins that store or apply them, so
 *     each queued entry may keep a whole block in memory. When the queue is
 *     full, verification waits until there is room before it reports the next
 *     verified block; block notifications, verification failures included,
 *     never wait on this queue. A bigger queue lets those plugins fall further
 *     behind for a while, at the cost of more blocks in memory. The queue size
 *     must be a power of two.
 * @param waitStrategy How ring handlers wait for the next message once they
 *     have caught up. {@code BLOCKING} (the default) blocks on a lock, so idle
 *     handlers cost no CPU. {@code PHASED_BACKOFF} yields briefly first.
 *     {@code SLEEPING} is the old behavior and only meant for rollback.
 * @param waitStrategyYieldTimeoutMicros How long a {@code PHASED_BACKOFF}
 *     handler keeps yielding after its last message before it blocks, in
 *     microseconds. Must not be negative.
 */
@ConfigData("messaging")
public record MessagingConfig(
        @Loggable @ConfigProperty(defaultValue = "512") int blockItemQueueSize,
        @Loggable @ConfigProperty(defaultValue = "1024") int blockNotificationQueueSize,
        @Loggable @ConfigProperty(defaultValue = "8") int unvalidatedBlockQueueSize,
        @Loggable @ConfigProperty(defaultValue = "8") int verifiedBlockQueueSize,
        @Loggable @ConfigProperty(defaultValue = "BLOCKING") MessagingWaitStrategy waitStrategy,
        @Loggable @ConfigProperty(defaultValue = "1000") long waitStrategyYieldTimeoutMicros) {
    /**
     * Constructor.
     */
    public MessagingConfig {
        Preconditions.requirePositive(blockItemQueueSize);
        Preconditions.requirePowerOfTwo(blockItemQueueSize);
        Preconditions.requirePositive(blockNotificationQueueSize);
        Preconditions.requirePowerOfTwo(blockNotificationQueueSize);
        Preconditions.requirePositive(unvalidatedBlockQueueSize);
        Preconditions.requirePowerOfTwo(unvalidatedBlockQueueSize);
        Preconditions.requirePositive(verifiedBlockQueueSize);
        Preconditions.requirePowerOfTwo(verifiedBlockQueueSize);
        Objects.requireNonNull(waitStrategy);
        Preconditions.requireGreaterOrEqual(waitStrategyYieldTimeoutMicros, 0L);
    }
}
