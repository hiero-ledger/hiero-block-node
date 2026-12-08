// SPDX-License-Identifier: Apache-2.0
package org.hiero.block.node.stream.subscriber;

import static java.util.Objects.requireNonNull;

import com.hedera.pbj.runtime.grpc.GrpcException;
import com.hedera.pbj.runtime.grpc.Pipeline;
import com.hedera.pbj.runtime.grpc.Pipelines;
import com.hedera.pbj.runtime.io.buffer.Bytes;
import com.swirlds.config.api.Configuration;
import edu.umd.cs.findbugs.annotations.NonNull;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.util.Collections;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletionService;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorCompletionService;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.hiero.block.api.BlockStreamSubscribeServiceInterface;
import org.hiero.block.api.SubscribeStreamRequest;
import org.hiero.block.api.SubscribeStreamResponse;
import org.hiero.block.api.SubscribeStreamResponse.Code;
import org.hiero.block.internal.SubscribeStreamResponseUnparsed;
import org.hiero.block.internal.SubscribeStreamResponseUnparsed.Builder;
import org.hiero.block.node.app.config.GlobalThrottleConfig;
import org.hiero.block.node.spi.BlockNodeContext;
import org.hiero.block.node.spi.BlockNodePlugin;
import org.hiero.block.node.spi.ServiceBuilder;
import org.hiero.block.node.spi.bulkhead.BlockReadBulkhead;
import org.hiero.block.node.spi.throttle.ContentAwareWeigher;
import org.hiero.block.node.spi.throttle.MethodWeight;
import org.hiero.block.node.spi.throttle.PerClientThrottleSettings;
import org.hiero.block.node.spi.throttle.ThrottleSpec;
import org.hiero.block.node.spi.throttle.WeightClass;
import org.hiero.block.node.stream.subscriber.BlockStreamSubscriberSession.SessionContext;
import org.hiero.metrics.LongCounter;
import org.hiero.metrics.LongGauge;
import org.hiero.metrics.core.MetricKey;
import org.hiero.metrics.core.MetricRegistry;

/**
 * Provides implementation for the block stream subscriber endpoints of the server. These handle incoming requests for block
 * stream from consumers.
 *
 * <p>The plugin registers itself with the service builder during initialization and manages
 * the lifecycle of subscriber connections.
 */
public class SubscriberServicePlugin implements BlockNodePlugin, BlockStreamSubscribeServiceInterface, ThrottleSpec {
    /** Metric key for the number of open subscriber connections */
    public static final MetricKey<LongGauge> METRIC_SUBSCRIBER_OPEN_CONNECTIONS =
            MetricKey.of("subscriber_open_connections", LongGauge.class).addCategory(METRICS_CATEGORY);
    /** Metric key for the number of subscriber errors */
    public static final MetricKey<LongCounter> METRIC_SUBSCRIBER_ERRORS =
            MetricKey.of("subscriber_errors", LongCounter.class).addCategory(METRICS_CATEGORY);
    /** Metric key for the number of subscriber sessions closed for exceeding the idle session limit */
    public static final MetricKey<LongCounter> METRIC_SUBSCRIBER_IDLE_SESSIONS_CLOSED =
            MetricKey.of("subscriber_idle_sessions_closed", LongCounter.class).addCategory(METRICS_CATEGORY);
    /** Metric key for the number of subscriber sessions ended by their call's cancel or deadline */
    public static final MetricKey<LongCounter> METRIC_SUBSCRIBER_CANCELLED_SESSIONS =
            MetricKey.of("subscriber_cancelled_sessions", LongCounter.class).addCategory(METRICS_CATEGORY);

    /** The logger for this class. */
    private final Logger LOGGER = System.getLogger(getClass().getName());
    /** The block node context, used to provide access to facilities */
    private BlockNodeContext context;
    /** The shared block-storage read bulkhead; protects storage independent of client identity */
    private BlockReadBulkhead blockReadBulkhead;
    /** A handler for client requests */
    private SubscribeBlockStreamHandler clientHandler;
    /** Per-client settings per weight class for subscribeBlockStream, computed once in {@link #init}. */
    private volatile Map<MethodWeight, PerClientThrottleSettings> throttleSettings = Map.of();
    /** Node-wide ceilings per weight class, computed once in {@link #init}. */
    private volatile Map<WeightClass, Integer> throttleCeilings = Map.of();
    /** Classifies subscribe requests as live or historical, created in {@link #init}; null if throttling is off. */
    private volatile ContentAwareWeigher subscribeWeigher;

    /*==================== BlockNodePlugin Methods ====================*/

    /**
     * {@inheritDoc}
     */
    @Override
    public void init(@NonNull final BlockNodeContext context, @NonNull final ServiceBuilder serviceBuilder) {
        this.context = requireNonNull(context);
        this.blockReadBulkhead = serviceBuilder.blockReadBulkhead();
        final SubscriberConfig subscriberConfig = context.configuration().getConfigData(SubscriberConfig.class);
        if (subscriberConfig.throttleEnabled()) {
            configureThrottling(subscriberConfig);
        } else {
            LOGGER.log(Level.INFO, "Admission control for subscribeBlockStream is off (subscriber.throttleEnabled)");
        }
        // register us as a service; a null port (the default) shares server.port
        serviceBuilder.registerGrpcService(subscriberConfig.port(), this);
    }

    /**
     * Build the admission settings, ceilings and weigher, before the service is registered, since
     * registration reads them through {@link ThrottleSpec}.
     */
    private void configureThrottling(@NonNull final SubscriberConfig subscriberConfig) {
        final Configuration configuration = context.configuration();
        final GlobalThrottleConfig globalThrottleConfig = configuration.getConfigData(GlobalThrottleConfig.class);
        final String methodName = BlockStreamSubscribeServiceMethod.subscribeBlockStream.name();
        this.throttleSettings = Map.of(
                new MethodWeight(methodName, WeightClass.STANDARD),
                configuration.getConfigData(SubscribeLiveThrottleConfig.class).toSettings(),
                new MethodWeight(methodName, WeightClass.HEAVY),
                configuration
                        .getConfigData(SubscribeHistoricalThrottleConfig.class)
                        .toSettings());
        this.throttleCeilings = Map.of(
                WeightClass.STANDARD, globalThrottleConfig.subscribeLiveMaxConcurrent(),
                WeightClass.HEAVY, globalThrottleConfig.subscribeHistoricalMaxConcurrent());
        this.subscribeWeigher = new SubscribeStreamWeigher(
                context.applicationStateFacility()::availableBlockSet,
                globalThrottleConfig.historicalThresholdBlocks());
        if (subscriberConfig.idleSessionTimeoutSeconds() == 0) {
            LOGGER.log(
                    Level.WARNING,
                    "subscriber.idleSessionTimeoutSeconds is 0: a subscriber whose cancel never reaches the node "
                            + "keeps its admission permit until the connection closes");
        }
    }

    @Override
    public void start() {
        // Create the client handler and wait for it to start and reach a ready state.
        clientHandler = new SubscribeBlockStreamHandler(context, blockReadBulkhead);
    }

    @Override
    public void stop() {
        clientHandler.stop();
    }

    /*==================== BlockStreamSubscribeServiceInterface Methods ====================*/

    /**
     * {@inheritDoc}
     *
     * This is called each time a new stream consumer connects to the server.
     */
    @Override
    @NonNull
    public Pipeline<? super Bytes> open(
            @NonNull Method method, @NonNull RequestOptions opts, @NonNull Pipeline<? super Bytes> responses)
            throws GrpcException {
        LOGGER.log(Level.DEBUG, "Real Plugin Open called");
        final BlockStreamSubscribeServiceMethod subscriberServiceMethod = (BlockStreamSubscribeServiceMethod) method;
        return switch (subscriberServiceMethod) {
            case subscribeBlockStream -> {
                // subscribeBlockStream is server streaming end point, so the client sends a single request, and the
                // server sends many responses
                final SubscribeCall call = new SubscribeCall(clientHandler);
                final Pipeline<? super Bytes> requests =
                        Pipelines.<SubscribeStreamRequest, SubscribeStreamResponseUnparsed>serverStreaming()
                                .mapRequest(SubscribeStreamRequest.PROTOBUF::parse)
                                .method(call)
                                .mapResponse(SubscribeStreamResponseUnparsed.PROTOBUF::toBytes)
                                .respondTo(responses)
                                .build();
                yield call.endSessionWithCall(requests);
            }
        };
    }

    /**
     * Does nothing but is required by the interface. We override the open method directly to handle requests.
     */
    @Override
    public void subscribeBlockStream(
            SubscribeStreamRequest request, Pipeline<? super SubscribeStreamResponse> replies) {
        // This method is not used as wr override the open method directly, but is required by the interface.
    }

    /*==================== ThrottleSpec Methods ====================*/

    /** {@inheritDoc} */
    @NonNull
    @Override
    public Optional<ContentAwareWeigher> weigher() {
        return Optional.ofNullable(subscribeWeigher);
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

    // Visible for Testing
    Map<Long, BlockStreamSubscriberSession> getOpenSessions() {
        return clientHandler.getOpenSessions();
    }

    /**
     * Handler for block stream subscription requests from clients. Handles creation of session, assigning a clientId and managing futures.
     */
    static class SubscribeBlockStreamHandler {
        private final Logger LOGGER = System.getLogger(getClass().getName());
        /** Count of active sessions, because LongGauge doesn't support increment/decrement */
        private final AtomicLong sessionCount = new AtomicLong(0L);
        /** The next client id to use when a new client session is created */
        private final AtomicLong nextClientId = new AtomicLong(0);
        /** A context that applies to the pipeline this handler supports. */
        private final BlockNodeContext context;
        /** The shared block-storage read bulkhead; protects storage independent of client identity */
        private final BlockReadBulkhead blockReadBulkhead;
        /** Set of open client sessions */
        private volatile Map<Long, BlockStreamSubscriberSession> openSessions;
        // Metrics
        /** Counter for errors while streaming to subscribers */
        private final LongCounter.Measurement subscriberErrorsCounter;
        /** Counter for sessions closed for exceeding the idle session limit */
        private final LongCounter.Measurement idleSessionsClosedCounter;
        /** Counter for sessions ended because their call was cancelled or its deadline passed */
        private final LongCounter.Measurement cancelledSessionsCounter;
        /** Gauge for number of subscribers */
        private final LongGauge.Measurement numberOfSubscribers;

        private final ExecutorService virtualThreadExecutor;
        private volatile CompletionService<BlockStreamSubscriberSession> streamSessions;
        /** Dedicated executor for the periodic session reaper, separate from {@link #virtualThreadExecutor}. */
        private final ScheduledExecutorService reaperExecutor;

        private SubscribeBlockStreamHandler(
                @NonNull final BlockNodeContext context, @NonNull final BlockReadBulkhead blockReadBulkhead) {
            this.context = requireNonNull(context);
            this.blockReadBulkhead = requireNonNull(blockReadBulkhead);
            openSessions = new ConcurrentSkipListMap<>();
            virtualThreadExecutor = context.threadPoolManager().getVirtualThreadExecutor();
            streamSessions = new ExecutorCompletionService<>(virtualThreadExecutor);
            // create the metrics
            final MetricRegistry metricRegistry = context.metricRegistry();
            numberOfSubscribers = metricRegistry
                    .register(LongGauge.builder(METRIC_SUBSCRIBER_OPEN_CONNECTIONS)
                            .setDescription("Connected subscribers"))
                    .getOrCreateNotLabeled();
            subscriberErrorsCounter = metricRegistry
                    .register(LongCounter.builder(METRIC_SUBSCRIBER_ERRORS)
                            .setDescription("Errors while streaming to subscribers"))
                    .getOrCreateNotLabeled();
            idleSessionsClosedCounter = metricRegistry
                    .register(LongCounter.builder(METRIC_SUBSCRIBER_IDLE_SESSIONS_CLOSED)
                            .setDescription("Subscriber sessions closed for exceeding the idle session limit"))
                    .getOrCreateNotLabeled();
            cancelledSessionsCounter = metricRegistry
                    .register(
                            LongCounter.builder(METRIC_SUBSCRIBER_CANCELLED_SESSIONS)
                                    .setDescription(
                                            "Subscriber sessions ended because their call was cancelled or its deadline passed"))
                    .getOrCreateNotLabeled();
            reaperExecutor = context.threadPoolManager()
                    .createVirtualThreadScheduledExecutor(
                            1, "SubscriberSessionReaper", this::onReaperUncaughtException);
            final long reapIntervalSeconds = context.configuration()
                    .getConfigData(SubscriberConfig.class)
                    .completedSessionReapIntervalSeconds();
            reaperExecutor.scheduleAtFixedRate(
                    this::reapCompletedSessions, reapIntervalSeconds, reapIntervalSeconds, TimeUnit.SECONDS);
        }

        private void onReaperUncaughtException(final Thread thread, final Throwable error) {
            LOGGER.log(
                    Level.ERROR, "Uncaught exception in subscriber session reaper thread {0}", thread.getName(), error);
        }

        /** Drains already-completed sessions; non-blocking, so it never stalls on a running one. */
        private void reapCompletedSessions() {
            final CompletionService<BlockStreamSubscriberSession> streams = streamSessions;
            if (streams == null) {
                return;
            }
            try {
                Future<BlockStreamSubscriberSession> completedSessionFuture;
                while (!Thread.currentThread().isInterrupted() && (completedSessionFuture = streams.poll()) != null) {
                    handleCompletedStream(completedSessionFuture);
                }
            } catch (final InterruptedException e) {
                Thread.currentThread().interrupt();
            } catch (final RuntimeException e) {
                LOGGER.log(Level.WARNING, "Subscriber session reaper run failed, retrying next interval", e);
            }
        }

        private void stop() {
            // Stop the reaper and wait out an in-flight run, so it can't take a future the drain below waits on.
            reaperExecutor.shutdown();
            try {
                if (!reaperExecutor.awaitTermination(5, TimeUnit.SECONDS)) {
                    reaperExecutor.shutdownNow();
                }
            } catch (final InterruptedException e) {
                reaperExecutor.shutdownNow();
                Thread.currentThread().interrupt();
            }
            // Stop allowing new connection threads.
            CompletionService<BlockStreamSubscriberSession> sessionsToClose = streamSessions;
            streamSessions = null;
            Map<Long, BlockStreamSubscriberSession> closeableSessions = openSessions;
            openSessions = null;
            // Close all connections and notify the clients.
            // Handle a nigh impossible situation where stop is called twice.
            if (closeableSessions != null) {
                for (final BlockStreamSubscriberSession session : closeableSessions.values()) {
                    session.close(SubscribeStreamResponse.Code.SUCCESS);
                }
                // Make sure all the threads complete.
                while (!closeableSessions.isEmpty() && sessionsToClose != null) {
                    try {
                        // This blocks until the session thread ends, but the close
                        // calls above _should have_ ended all the threads already.
                        closeableSessions.remove(sessionsToClose.take().get().clientId());
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    } catch (ExecutionException e) {
                        // This should never happen, but if it does, log the error.
                        final String message = "Error ending subscriber session: {0}.";
                        LOGGER.log(Level.ERROR, message, e);
                    }
                }
            }
        }

        /**
         * Start a session for one subscribe request, and wait until it is ready.
         *
         * @param request the subscribe request
         * @param responsePipeline the pipeline for the call's responses
         * @param call the call the request belongs to; its end from the client side ends the session
         * @throws InterruptedException if interrupted while waiting for the session to start
         */
        void apply(
                @NonNull final SubscribeStreamRequest request,
                @NonNull final Pipeline<? super SubscribeStreamResponseUnparsed> responsePipeline,
                @NonNull final SubscribeCall call)
                throws InterruptedException {
            final long clientId = nextClientId.getAndIncrement();
            final CountDownLatch sessionReadyLatch = new CountDownLatch(1);
            // IMPORTANT! Assign these to local variables to avoid potential
            // concurrent modification issues.
            final CompletionService<BlockStreamSubscriberSession> streams = streamSessions;
            final Map<Long, BlockStreamSubscriberSession> sessions = openSessions;
            if (streams != null && sessions != null) {
                final SessionContext sessionContext =
                        SessionContext.create(clientId, request, context, blockReadBulkhead);
                final BlockStreamSubscriberSession blockStreamSession =
                        new BlockStreamSubscriberSession(sessionContext, responsePipeline, context, sessionReadyLatch);
                // Register before submitting, so the reaper can never reap it before it's tracked.
                sessions.put(clientId, blockStreamSession);
                numberOfSubscribers.set(sessionCount.incrementAndGet());
                call.attach(blockStreamSession);
                streams.submit(blockStreamSession);
                // Wait for the session to start
                try {
                    sessionReadyLatch.await();
                } catch (final InterruptedException e) {
                    // PBJ fails the call when this throws, so the session must not keep serving it.
                    blockStreamSession.cancel();
                    throw e;
                }
            } else {
                failStreamRequest(responsePipeline);
            }
        }

        /**
         * Sends an error response to the client if a new request cannot be fulfilled.
         * <p>
         * This is typically called when a request comes in after the handler is
         * processing a stop or shut down.
         */
        private void failStreamRequest(
                @NonNull final Pipeline<? super SubscribeStreamResponseUnparsed> responsePipeline) {
            final Builder response =
                    SubscribeStreamResponseUnparsed.newBuilder().status(Code.NOT_AVAILABLE);
            responsePipeline.onNext(response.build());
            try {
                responsePipeline.onComplete();
            } catch (RuntimeException e) {
                // If the pipeline cannot be completed, log and suppress this exception.
                final String message = "Suppressed client error when \"failing\" stream for new client %n%s";
                LOGGER.log(Level.DEBUG, message.formatted(e.getMessage()), e);
            }
        }

        private void handleCompletedStream(final Future<BlockStreamSubscriberSession> completedSessionFuture)
                throws InterruptedException {
            try {
                BlockStreamSubscriberSession completedSession = completedSessionFuture.get();
                long clientId = completedSession.clientId();
                // Remove the completed session from open sessions.
                final Map<Long, BlockStreamSubscriberSession> sessions = openSessions;
                if (sessions != null) sessions.remove(clientId);
                final Exception failureCause = completedSession.getSessionFailedCause();
                if (failureCause != null) {
                    // If the session failed, log the failure.
                    // Subscribers can reconnect or retry, so this is only an informational log.
                    final String message = "Subscriber session %(,d failed due to {0}.".formatted(clientId);
                    LOGGER.log(Level.INFO, message, failureCause);
                    subscriberErrorsCounter.increment();
                } else if (completedSession.closedForIdle()) {
                    idleSessionsClosedCounter.increment();
                } else if (completedSession.cancelled()) {
                    LOGGER.log(Level.DEBUG, "Subscriber session {0} ended because its call ended", clientId);
                    cancelledSessionsCounter.increment();
                } else {
                    // Otherwise, log that the session completed successfully.
                    LOGGER.log(Level.TRACE, "Subscriber session %(,d completed successfully.".formatted(clientId));
                }
            } catch (final CancellationException | ExecutionException e) {
                // Note, this only happens if something truly unexpected (i.e. an Error) caused
                // the session to fail, so the error is significant.
                final String message = "Subscriber session failed due to unhandled %s:%n{0}.".formatted(e.getCause());
                LOGGER.log(Level.ERROR, message, e);
                subscriberErrorsCounter.increment();
            }
            // Decrement the session count and update the metric.
            numberOfSubscribers.set(sessionCount.decrementAndGet());
        }

        /*==================== Testing Access Methods ====================*/
        /**
         * Testing method to provide visibility into the open sessions (which are message handlers)
         * so we can trigger messaging behaviors and see results.
         */
        Map<Long, BlockStreamSubscriberSession> getOpenSessions() {
            return Collections.unmodifiableMap(openSessions);
        }
    }
}
