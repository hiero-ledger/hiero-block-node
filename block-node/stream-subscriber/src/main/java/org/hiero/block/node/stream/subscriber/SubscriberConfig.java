// SPDX-License-Identifier: Apache-2.0
package org.hiero.block.node.stream.subscriber;

import com.swirlds.config.api.ConfigData;
import com.swirlds.config.api.ConfigProperty;
import com.swirlds.config.api.validation.annotation.Max;
import com.swirlds.config.api.validation.annotation.Min;
import org.hiero.block.node.base.Loggable;

/**
 * Use this configuration across the stream subscriber plugin.
 *
 * @param liveQueueSize The size of the queue used to transfer live batches
 *     between the messaging and the client thread.<br/>
 *     This value is a number of _batches_, not blocks, so generally this should
 *     be around 100 times the number of blocks that should be pending at any
 *     moment (i.e. a typical block is 100 batches, so to support 50 blocks this
 *     value would be 5000).
 * @param maximumFutureRequest The furthest in the future a request can set the
 *     start block for a stream.  If a request specifies a start block further
 *     than this many blocks above the latest known "live" block, the request will
 *     be rejected.
 * @param minimumLiveQueueCapacity The minimum available capacity in the live queue
 *     that the session will try to maintain.  If there is less than this much
 *     capacity available, the session will drop the oldest full blocks (at the queue head)
 *     in the queue until at least this many batches can be added without blocking.<br/>
 *     This value should typically be around 10% of the live queue size.
 * @param maxChunkSizeBytes The maximum size in bytes for a chunk of block items
 *     when streaming historical blocks. Large blocks are split into chunks to stay
 *     within PBJ's buffer allocation limit (4MB). The default of 1MB provides
 *     headroom for protobuf overhead. If a single item exceeds this limit but is
 *     under 4MB, it will be sent by itself.
 * @param maxProtobufMessageSizeBytes The maximum protobuf message size, in bytes,
 *     accepted while parsing a block that is streamed to a subscriber.
 * @param port The dedicated port this plugin's gRPC service binds to. When {@code null} (the
 *     default) the plugin shares the default {@code server.port}. When set it must be a valid port
 *     in {@code 1024}-{@code 65535}; no {@code @Min}/{@code @Max} is declared because those
 *     validators reject a {@code null} value (they would fail when the property is unset), so the
 *     range is enforced by the web server when binding.
 * @param completedSessionReapIntervalSeconds How often the background reaper drains completed
 *     subscriber sessions from tracked state, independent of new client traffic.
 * @param idleSessionTimeoutSeconds How long a session may go without sending anything to its
 *     client before the node ends it with a {@code SUCCESS} status, so the client can reconnect
 *     from the next block. Bounds sessions whose client disconnected while the session was waiting
 *     for blocks, which are otherwise never detected. Skipping live blocks before a future start
 *     block resets the limit. Each session adds a random extra of up to 10% of this value, so
 *     sessions idled by the same stall don't all reconnect at once. The limit also ends healthy
 *     sessions while no blocks arrive (network quiescence, freeze or publisher outage), so the
 *     default is long enough that this costs one reconnect per subscriber every 30 minutes.
 *     {@code 0} disables the limit.
 * @param throttleEnabled Whether {@code subscribeBlockStream} calls go through admission control
 *     ({@code throttle.subscribeLive.*}, {@code throttle.subscribeHistorical.*} and the
 *     {@code throttle.global.subscribe*MaxConcurrent} ceilings). {@code false} admits every call,
 *     as before throttling; use it only to rule throttling out while diagnosing a problem.
 */
// spotless:off - long annotations on record components must stay on one line
@ConfigData("subscriber")
public record SubscriberConfig(
        @Loggable @ConfigProperty(defaultValue = "4000") @Min(100) int liveQueueSize,
        @Loggable @ConfigProperty(defaultValue = "4000") @Min(10) long maximumFutureRequest,
        @Loggable @ConfigProperty(defaultValue = "400") @Min(10) int minimumLiveQueueCapacity,
        @Loggable @ConfigProperty(defaultValue = "1_048_576") @Min(100_000) int maxChunkSizeBytes,
        // defaultValue must match DEFAULT_MAX_PROTOBUF_MESSAGE_SIZE_BYTES (annotation requires a String literal)
        @Loggable @ConfigProperty(defaultValue = "131_072_000") @Min(1_048_576) @Max(1_610_612_736) int maxProtobufMessageSizeBytes,
        @Loggable @ConfigProperty(defaultValue = ConfigProperty.NULL_DEFAULT_VALUE) Integer port,
        @Loggable @ConfigProperty(defaultValue = "5") @Min(1) long completedSessionReapIntervalSeconds,
        @Loggable @ConfigProperty(defaultValue = "1800") @Min(0) long idleSessionTimeoutSeconds,
        @Loggable @ConfigProperty(defaultValue = "true") boolean throttleEnabled) {
    /** Default for {@code maxProtobufMessageSizeBytes}; must match the {@code @ConfigProperty(defaultValue = ...)} literal above. */
    public static final int DEFAULT_MAX_PROTOBUF_MESSAGE_SIZE_BYTES = 131_072_000;
}
// spotless:on
