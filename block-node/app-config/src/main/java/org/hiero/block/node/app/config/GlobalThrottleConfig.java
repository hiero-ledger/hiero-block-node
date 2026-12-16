// SPDX-License-Identifier: Apache-2.0
package org.hiero.block.node.app.config;

import com.swirlds.config.api.ConfigData;
import com.swirlds.config.api.ConfigProperty;
import com.swirlds.config.api.validation.annotation.Min;
import org.hiero.block.node.base.Loggable;

/// Node-wide concurrency ceilings for throttled gRPC methods, one field per method, plus the
/// permit hold limit for unary methods.
///
/// These ceilings allocate the node's total shared capacity across every throttled API, a
/// node-level view no single plugin can reason about on its own. See
/// `docs/design/apis/api-throttling.md` ("Configuration ownership").
///
/// @param serverStatusMaxConcurrent maximum concurrent in-flight `serverStatus` calls across all clients
/// @param serverStatusDetailMaxConcurrent maximum concurrent in-flight `serverStatusDetail` calls
///     across all clients
/// @param getAddressBookMaxConcurrent maximum concurrent in-flight `getAddressBook` calls across all
///     clients
/// @param getTssDataMaxConcurrent maximum concurrent in-flight `getTssData` calls across all clients
/// @param getBlockMaxConcurrent maximum concurrent in-flight `getBlock` calls across all clients.
///     Kept below `blockReadBulkhead.permits` so `getBlock` alone can never take every read permit
///     away from subscriber catch-up.
/// @param subscribeBlockStreamMaxConcurrent maximum concurrent open `subscribeBlockStream`
///     subscriptions across all clients
/// @param unaryMaxPermitHoldSeconds age after which a unary call's still-held permit is
///     force-released by the permit reaper; `0` never reaps. Only corrects the throttle's
///     accounting for calls whose completion signal never arrived, it does not terminate any call.
@ConfigData("throttle.global")
public record GlobalThrottleConfig(
        @Loggable @ConfigProperty(defaultValue = "1000") @Min(1)
        int serverStatusMaxConcurrent,

        @Loggable @ConfigProperty(defaultValue = "1000") @Min(1)
        int serverStatusDetailMaxConcurrent,

        @Loggable @ConfigProperty(defaultValue = "100") @Min(1)
        int getAddressBookMaxConcurrent,

        @Loggable @ConfigProperty(defaultValue = "500") @Min(1)
        int getTssDataMaxConcurrent,

        @Loggable @ConfigProperty(defaultValue = "40") @Min(1)
        int getBlockMaxConcurrent,

        @Loggable @ConfigProperty(defaultValue = "200") @Min(1)
        int subscribeBlockStreamMaxConcurrent,

        @Loggable @ConfigProperty(defaultValue = "60") @Min(0)
        int unaryMaxPermitHoldSeconds) {}
