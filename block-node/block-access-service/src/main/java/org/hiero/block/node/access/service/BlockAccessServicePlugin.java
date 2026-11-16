// SPDX-License-Identifier: Apache-2.0
package org.hiero.block.node.access.service;

import static java.lang.System.Logger.Level.DEBUG;
import static java.lang.System.Logger.Level.ERROR;
import static org.hiero.block.node.base.ParseHelper.standardParse;

import com.hedera.pbj.runtime.grpc.GrpcException;
import com.hedera.pbj.runtime.grpc.GrpcStatus;
import com.hedera.pbj.runtime.grpc.Pipeline;
import com.hedera.pbj.runtime.grpc.Pipelines;
import com.hedera.pbj.runtime.io.buffer.Bytes;
import com.swirlds.config.api.Configuration;
import edu.umd.cs.findbugs.annotations.NonNull;
import java.util.Map;
import java.util.Optional;
import org.hiero.block.api.BlockAccessServiceInterface;
import org.hiero.block.api.BlockRequest;
import org.hiero.block.api.BlockResponse;
import org.hiero.block.api.BlockResponse.Code;
import org.hiero.block.internal.BlockResponseUnparsed;
import org.hiero.block.internal.BlockUnparsed;
import org.hiero.block.node.app.config.GlobalThrottleConfig;
import org.hiero.block.node.spi.ApplicationStateFacility;
import org.hiero.block.node.spi.BlockNodeContext;
import org.hiero.block.node.spi.BlockNodePlugin;
import org.hiero.block.node.spi.ServiceBuilder;
import org.hiero.block.node.spi.bulkhead.BlockReadBulkhead;
import org.hiero.block.node.spi.historicalblocks.BlockAccessor;
import org.hiero.block.node.spi.historicalblocks.BlockRangeSet;
import org.hiero.block.node.spi.historicalblocks.HistoricalBlockFacility;
import org.hiero.block.node.spi.throttle.ContentAwareWeigher;
import org.hiero.block.node.spi.throttle.MethodWeight;
import org.hiero.block.node.spi.throttle.PerClientThrottleSettings;
import org.hiero.block.node.spi.throttle.ThrottleSpec;
import org.hiero.block.node.spi.throttle.WeightClass;
import org.hiero.metrics.LongCounter;
import org.hiero.metrics.core.MetricKey;
import org.hiero.metrics.core.MetricRegistry;

/**
 * Plugin that implements the BlockAccessService and provides the 'block' RPC.
 */
public class BlockAccessServicePlugin implements BlockNodePlugin, BlockAccessServiceInterface, ThrottleSpec {
    /** Metric key for the number of get block requests */
    public static final MetricKey<LongCounter> METRIC_GET_BLOCK_REQUESTS =
            MetricKey.of("get_block_requests", LongCounter.class).addCategory(METRICS_CATEGORY);
    /** Metric key for the number of successful get block requests */
    public static final MetricKey<LongCounter> METRIC_GET_BLOCK_REQUESTS_SUCCESS =
            MetricKey.of("get_block_requests_success", LongCounter.class).addCategory(METRICS_CATEGORY);
    /** Metric key for the number of get block requests where the block was not available */
    public static final MetricKey<LongCounter> METRIC_GET_BLOCK_REQUESTS_NOT_AVAILABLE =
            MetricKey.of("get_block_requests_not_available", LongCounter.class).addCategory(METRICS_CATEGORY);
    /** Metric key for the number of get block requests where the block was not found */
    public static final MetricKey<LongCounter> METRIC_GET_BLOCK_REQUESTS_NOT_FOUND =
            MetricKey.of("get_block_requests_not_found", LongCounter.class).addCategory(METRICS_CATEGORY);

    /** The name of the getBlock gRPC method, as used in throttle settings. */
    private static final String GET_BLOCK_METHOD = "getBlock";

    /** The logger for this class. */
    private final System.Logger LOGGER = System.getLogger(getClass().getName());
    /** The block provider */
    private HistoricalBlockFacility blockProvider;
    /** The shared block-storage read bulkhead; protects storage independent of client identity */
    private BlockReadBulkhead blockReadBulkhead;
    /** The authority on available blocks; supplies the chain tip for live/historical classification */
    private ApplicationStateFacility applicationState;
    /** Per-client settings per weight class for getBlock, computed once in {@link #init}; see {@link ThrottleSpec}. */
    private volatile Map<MethodWeight, PerClientThrottleSettings> throttleSettings = Map.of();
    /** Node-wide ceilings per weight class, computed once in {@link #init}; see {@link ThrottleSpec}. */
    private volatile Map<WeightClass, Integer> throttleCeilings = Map.of();
    /** Classifies getBlock requests as live or historical, created in {@link #init}. */
    private volatile ContentAwareWeigher getBlockWeigher;
    /** Counter for the number of requests */
    private LongCounter.Measurement requestCounter;
    /** Counter for the number of responses Success */
    private LongCounter.Measurement responseCounterSuccess;
    /** Counter for the number of responses not available */
    private LongCounter.Measurement responseCounterNotAvailable;
    /** Counter for the number of responses not found */
    private LongCounter.Measurement responseCounterNotFound;

    // ==== BlockAccessServiceInterface Methods ========================================================================

    /**
     * {@inheritDoc}
     * <p>
     * Override to use unparsed response type, avoiding full block parsing.
     * This prevents parse failures when proto versions differ between CN and BN,
     * and improves performance by not parsing block items unnecessarily.
     */
    @Override
    @NonNull
    public Pipeline<? super Bytes> open(
            @NonNull final Method method,
            @NonNull final RequestOptions options,
            @NonNull final Pipeline<? super Bytes> replies) {
        final BlockAccessServiceMethod blockAccessServiceMethod = (BlockAccessServiceMethod) method;
        return switch (blockAccessServiceMethod) {
            case getBlock ->
                Pipelines.<BlockRequest, BlockResponseUnparsed>unary()
                        .mapRequest(bytes -> standardParse(BlockRequest.PROTOBUF, bytes))
                        .method(this::getBlockUnparsed)
                        .mapResponse(BlockResponseUnparsed.PROTOBUF::toBytes)
                        .respondTo(replies)
                        .build();
        };
    }

    /**
     * Handle a request for a single block, returning unparsed block data.
     *
     * @param request the request containing the block number or latest flag
     * @return the response containing the unparsed block or an error status
     */
    private BlockResponseUnparsed getBlockUnparsed(BlockRequest request) {
        requestCounter.increment();
        try {
            // Take one snapshot so every check below sees a consistent view of available blocks.
            final BlockRangeSet availableBlocks = applicationState.availableBlockSet();
            long blockNumberToRetrieve;
            // The block number and retrieve latest are mutually exclusive in
            // the proto definition, so no need to check for that here.
            // if retrieveLatest is set, or the request is for the largest possible block number, get the latest block.
            if (request.hasBlockNumber() && request.blockNumber() >= 0) {
                blockNumberToRetrieve = request.blockNumber();
                LOGGER.log(DEBUG, "Received `block_number` BlockRequest, retrieving block: {0}", blockNumberToRetrieve);
            } else if ((request.hasRetrieveLatest() && request.retrieveLatest())
                    || (request.hasBlockNumber() && request.blockNumber() == -1)) {
                blockNumberToRetrieve = availableBlocks.max();
                LOGGER.log(
                        DEBUG, "Received 'retrieveLatest' BlockRequest, retrieving block={0}", blockNumberToRetrieve);
            } else {
                LOGGER.log(DEBUG, "Invalid request, 'retrieve_latest' or a valid 'block number' is required.");
                return new BlockResponseUnparsed(Code.INVALID_REQUEST, null);
            }
            // Check if block is within the available range
            if (!availableBlocks.contains(blockNumberToRetrieve)) {
                long lowestBlockNumber = availableBlocks.min();
                long highestBlockNumber = availableBlocks.max();
                LOGGER.log(
                        DEBUG,
                        "Requested block {0} is outside available range [{1}, {2}]",
                        blockNumberToRetrieve,
                        lowestBlockNumber,
                        highestBlockNumber);
                responseCounterNotAvailable.increment();
                return new BlockResponseUnparsed(Code.NOT_AVAILABLE, null);
            }
            // A single request/response exchange: reject immediately if exhausted, rather than queuing.
            if (!blockReadBulkhead.tryAcquire(BlockReadBulkhead.Method.GET_BLOCK)) {
                throw new GrpcException(GrpcStatus.RESOURCE_EXHAUSTED, "block storage read capacity exhausted");
            }
            try {
                // Retrieve the block
                try (final BlockAccessor accessor = blockProvider.block(blockNumberToRetrieve)) {
                    if (accessor != null) {
                        // Use blockUnparsed() to avoid full parsing of block items
                        final BlockUnparsed block = accessor.blockUnparsed();
                        if (block != null) {
                            responseCounterSuccess.increment();
                            return new BlockResponseUnparsed(Code.SUCCESS, block);
                        }
                    }
                    responseCounterNotFound.increment();
                    return new BlockResponseUnparsed(Code.NOT_FOUND, null);
                }
            } finally {
                blockReadBulkhead.release();
            }
        } catch (final GrpcException e) {
            // Not an internal failure; propagate so the caller sees RESOURCE_EXHAUSTED instead of
            // the generic RuntimeException handling below.
            throw e;
        } catch (final RuntimeException e) {
            final String message = "Failed to retrieve block number %d.".formatted(request.blockNumber());
            LOGGER.log(ERROR, message, e);
            responseCounterNotFound.increment();
            return new BlockResponseUnparsed(Code.NOT_FOUND, null);
        }
    }

    // ==== "dead" method required by the interface ====
    @Override
    public BlockResponse getBlock(BlockRequest request) {
        // do nothing; in order to use unparsed alternatives we must override
        // open instead of this method.
        return null;
    }

    // ==== BlockNodePlugin Methods ====================================================================================

    /**
     * {@inheritDoc}
     */
    @Override
    public String name() {
        return "BlockAccessServicePlugin";
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public void init(BlockNodeContext context, ServiceBuilder serviceBuilder) {
        // Create the metrics
        final MetricRegistry metricRegistry = context.metricRegistry();
        requestCounter = metricRegistry
                .register(LongCounter.builder(METRIC_GET_BLOCK_REQUESTS).setDescription("Number of get block requests"))
                .getOrCreateNotLabeled();
        responseCounterSuccess = metricRegistry
                .register(LongCounter.builder(METRIC_GET_BLOCK_REQUESTS_SUCCESS)
                        .setDescription("Successful single block requests"))
                .getOrCreateNotLabeled();
        responseCounterNotAvailable = metricRegistry
                .register(LongCounter.builder(METRIC_GET_BLOCK_REQUESTS_NOT_AVAILABLE)
                        .setDescription("Requests for blocks that were not available"))
                .getOrCreateNotLabeled();
        responseCounterNotFound = metricRegistry
                .register(LongCounter.builder(METRIC_GET_BLOCK_REQUESTS_NOT_FOUND)
                        .setDescription("Requests for blocks that were not found"))
                .getOrCreateNotLabeled();
        // Get the block provider
        this.blockProvider = context.historicalBlockProvider();
        this.blockReadBulkhead = serviceBuilder.blockReadBulkhead();
        this.applicationState = context.applicationStateFacility();
        final Configuration configuration = context.configuration();
        final GetBlockHistoricalThrottleConfig historicalConfig =
                configuration.getConfigData(GetBlockHistoricalThrottleConfig.class);
        final GlobalThrottleConfig globalThrottleConfig = configuration.getConfigData(GlobalThrottleConfig.class);
        this.throttleSettings = Map.of(
                new MethodWeight(GET_BLOCK_METHOD, WeightClass.STANDARD),
                configuration.getConfigData(GetBlockLiveThrottleConfig.class).toSettings(),
                new MethodWeight(GET_BLOCK_METHOD, WeightClass.HEAVY),
                historicalConfig.toSettings());
        this.throttleCeilings = Map.of(
                WeightClass.STANDARD, globalThrottleConfig.getBlockLiveMaxConcurrent(),
                WeightClass.HEAVY, globalThrottleConfig.getBlockHistoricalMaxConcurrent());
        this.getBlockWeigher = new GetBlockWeigher(
                () -> applicationState.availableBlockSet().max(), historicalConfig.historicalThresholdBlocks());
        // Register this service; a null port (the default) shares server.port
        final Integer port =
                context.configuration().getConfigData(BlockAccessConfig.class).port();
        serviceBuilder.registerGrpcService(port, this);
    }

    // ==== ThrottleSpec Methods =======================================================================================

    /** {@inheritDoc} */
    @NonNull
    @Override
    public Optional<ContentAwareWeigher> weigher() {
        return Optional.ofNullable(getBlockWeigher);
    }

    /** {@inheritDoc} */
    @NonNull
    @Override
    public Map<MethodWeight, PerClientThrottleSettings> weightedPerClientSettings() {
        return throttleSettings;
    }

    /** {@inheritDoc} */
    @NonNull
    @Override
    public Map<WeightClass, Integer> weightedGlobalConcurrencyCeilings() {
        return throttleCeilings;
    }
}
