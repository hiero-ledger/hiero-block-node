// SPDX-License-Identifier: Apache-2.0
package org.hiero.block.node.stream.subscriber;

import com.swirlds.config.api.ConfigData;
import com.swirlds.config.api.ConfigProperty;
import com.swirlds.config.api.validation.annotation.Min;
import org.hiero.block.node.base.Loggable;
import org.hiero.block.node.spi.throttle.MethodThrottleConfig;

/// Per-client throttle settings for `subscribeBlockStream` calls that start at a historical block
/// ([org.hiero.block.node.spi.throttle.WeightClass#HEAVY]), stricter than the live settings. Sized
/// for block node to block node backfill, which opens short sessions about once a second per peer,
/// up to two at a time. The node-wide ceiling lives in the shared `GlobalThrottleConfig` (app-config).
///
/// @param ratePerSecond sustained new subscriptions per second allowed for one client
/// @param burstTolerance how many pacing intervals early a call may arrive and still be admitted
/// @param maxConcurrentPerClient maximum concurrent open subscriptions for one client
/// @param maxPermitHoldSeconds age after which a still-held permit is force-released; `0` never
///     reaps. Keep `0`: a subscription has no fixed length, so reaping would free the slots of
///     sessions that are still streaming
@ConfigData("throttle.subscribeHistorical")
public record SubscribeHistoricalThrottleConfig(
        @Loggable @ConfigProperty(defaultValue = "5") @Min(1)
        int ratePerSecond,

        @Loggable @ConfigProperty(defaultValue = "10") @Min(0)
        int burstTolerance,

        @Loggable @ConfigProperty(defaultValue = "8") @Min(1)
        int maxConcurrentPerClient,

        @Loggable @ConfigProperty(defaultValue = "0") @Min(0)
        int maxPermitHoldSeconds)
        implements MethodThrottleConfig {}
