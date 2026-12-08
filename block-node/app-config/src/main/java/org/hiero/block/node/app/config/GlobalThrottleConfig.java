// SPDX-License-Identifier: Apache-2.0
package org.hiero.block.node.app.config;

import com.swirlds.config.api.ConfigData;
import com.swirlds.config.api.ConfigProperty;
import com.swirlds.config.api.validation.annotation.Min;
import org.hiero.block.node.base.Loggable;

/// Node-wide concurrency ceilings for throttled gRPC methods, one field per method (per weight class
/// for `getBlock` and `subscribeBlockStream`), plus the shared live/historical threshold and
/// mechanism-wide client-state tuning.
///
/// These ceilings allocate the node's total shared capacity across every throttled API, a
/// node-level view no single plugin can reason about on its own, unlike per-client rate and
/// concurrency settings which the owning plugin configures itself. See
/// `docs/design/apis/api-throttling.md` ("Configuration ownership").
///
/// @param serverStatusMaxConcurrent maximum concurrent in-flight `serverStatus` calls across all clients
/// @param serverStatusDetailMaxConcurrent maximum concurrent in-flight `serverStatusDetail` calls
///     across all clients
/// @param getAddressBookMaxConcurrent maximum concurrent in-flight `getAddressBook` calls across all
///     clients
/// @param getTssDataMaxConcurrent maximum concurrent in-flight `getTssData` calls across all clients
/// @param getBlockLiveMaxConcurrent maximum concurrent in-flight `getBlock` calls for a live/recent
///     block, across all clients
/// @param getBlockHistoricalMaxConcurrent maximum concurrent in-flight `getBlock` calls for a
///     historical/archived block, across all clients; keep it below the shared block-read
///     bulkhead's permit count so historical reads cannot take every permit
/// @param subscribeLiveMaxConcurrent maximum concurrent open `subscribeBlockStream` calls that
///     start live or at a recent block, across all clients
/// @param subscribeHistoricalMaxConcurrent maximum concurrent open `subscribeBlockStream` calls
///     that start at a historical block, across all clients
/// @param historicalThresholdBlocks a request is historical if it targets a block more than this
///     many blocks behind the current maximum available block; shared by every method that
///     classifies requests as live or historical, so they agree on what counts as historical
/// @param clientStateTtlMinutes how long a throttled method keeps a client's rate/concurrency
///     state after its last call before the entry becomes eligible for eviction
/// @param clientStateSweepIntervalMinutes how often the backstop sweep for stale client entries runs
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

        @Loggable @ConfigProperty(defaultValue = "200") @Min(1)
        int getBlockLiveMaxConcurrent,

        @Loggable @ConfigProperty(defaultValue = "30") @Min(1)
        int getBlockHistoricalMaxConcurrent,

        @Loggable @ConfigProperty(defaultValue = "200") @Min(1)
        int subscribeLiveMaxConcurrent,

        @Loggable @ConfigProperty(defaultValue = "50") @Min(1)
        int subscribeHistoricalMaxConcurrent,

        @Loggable @ConfigProperty(defaultValue = "96000") @Min(0)
        long historicalThresholdBlocks,

        @Loggable @ConfigProperty(defaultValue = "30") @Min(1)
        int clientStateTtlMinutes,

        @Loggable @ConfigProperty(defaultValue = "5") @Min(1)
        int clientStateSweepIntervalMinutes) {}
