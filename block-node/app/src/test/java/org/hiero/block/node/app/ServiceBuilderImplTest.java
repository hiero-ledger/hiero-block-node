// SPDX-License-Identifier: Apache-2.0
package org.hiero.block.node.app;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.hedera.pbj.grpc.helidon.PbjRouting;
import com.hedera.pbj.runtime.grpc.Pipeline;
import com.hedera.pbj.runtime.grpc.ServiceInterface;
import com.hedera.pbj.runtime.io.buffer.Bytes;
import io.helidon.common.socket.SocketOptions;
import io.helidon.webserver.ListenerConfig;
import io.helidon.webserver.WebServerConfig;
import io.helidon.webserver.http.HttpRouting;
import io.helidon.webserver.http.HttpService;
import io.helidon.webserver.http2.Http2Config;
import io.helidon.webserver.spi.ProtocolConfig;
import java.net.StandardSocketOptions;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import org.hiero.block.node.app.config.BlockReadBulkheadConfig;
import org.hiero.block.node.app.config.GlobalThrottleConfig;
import org.hiero.block.node.app.config.ServerConfig;
import org.hiero.block.node.app.config.WebServerHttp2Config;
import org.hiero.block.node.spi.threading.ThreadPoolManager;
import org.hiero.block.node.spi.throttle.ContentAwareWeigher;
import org.hiero.block.node.spi.throttle.MethodWeight;
import org.hiero.block.node.spi.throttle.PerClientThrottleSettings;
import org.hiero.block.node.spi.throttle.StaleClientSweepable;
import org.hiero.block.node.spi.throttle.ThrottleExempt;
import org.hiero.block.node.spi.throttle.ThrottleSpec;
import org.hiero.block.node.spi.throttle.ThrottledServiceInterface;
import org.hiero.block.node.spi.throttle.WeightClass;
import org.hiero.block.node.spi.throttle.WeightedThrottledServiceInterface;
import org.hiero.metrics.core.MetricRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

/**
 * Tests for {@link ServiceBuilderImpl} class which implements the {@link org.hiero.block.node.spi.ServiceBuilder}
 * interface for registering HTTP and PBJ GRPC services.
 */
class ServiceBuilderImplTest {

    private static final int PUBLISHER_PORT = 40840;
    private static final int CONSUMER_PORT = 40940;
    private static final int CUSTOM_PORT = 12345;

    private ServiceBuilderImpl serviceBuilder;

    @BeforeEach
    void setUp() {
        final Http2Config http2Config = Http2Config.builder().build();
        final SocketOptions socketOptions = SocketOptions.builder().build();
        ServerConfig testConfig = new ServerConfig(0, 0, 0, PUBLISHER_PORT, 0, 0, 0, 0, false, 0, 0);
        final GlobalThrottleConfig globalThrottleConfig =
                new GlobalThrottleConfig(1000, 1000, 500, 500, 200, 30, 200, 50, 96_000L, 30, 5);
        final BlockReadBulkheadConfig blockReadBulkheadConfig = new BlockReadBulkheadConfig(50);
        final MetricRegistry metricRegistry = MetricRegistry.builder().build();
        final ThreadPoolManager threadPoolManager = mock(ThreadPoolManager.class);
        // Mock executor; only throttled-registration tests trigger the lazy sweep start, and none assert on it.
        when(threadPoolManager.createVirtualThreadScheduledExecutor(
                        org.mockito.ArgumentMatchers.anyInt(),
                        org.mockito.ArgumentMatchers.any(),
                        org.mockito.ArgumentMatchers.any()))
                .thenReturn(mock(java.util.concurrent.ScheduledExecutorService.class));
        serviceBuilder = new ServiceBuilderImpl(
                testConfig,
                http2Config,
                socketOptions,
                globalThrottleConfig,
                blockReadBulkheadConfig,
                metricRegistry,
                threadPoolManager);
    }

    @Test
    @DisplayName("blockReadBulkhead should return a non-null, correctly-sized bulkhead")
    void blockReadBulkhead_returnsConfiguredBulkhead() {
        assertNotNull(serviceBuilder.blockReadBulkhead());
        assertEquals(50, serviceBuilder.blockReadBulkhead().totalPermits());
    }

    @Test
    @DisplayName("blockReadBulkhead should return the same shared instance on every call")
    void blockReadBulkhead_returnsSameInstance() {
        assertSame(serviceBuilder.blockReadBulkhead(), serviceBuilder.blockReadBulkhead());
    }

    @Test
    @DisplayName("registerGrpcService wraps a ThrottleSpec service using its own reported settings")
    void registerGrpcService_throttleSpec_wrapsService() {
        final ServiceInterface testService = new TestThrottledService(
                "TestService", Map.of("method", new PerClientThrottleSettings(10, 5, 3)), Map.of("method", 100));
        final PbjRouting.Builder spyBuilder = injectGrpcBuilderSpy(CONSUMER_PORT);

        serviceBuilder.registerGrpcService(CONSUMER_PORT, testService);

        final ArgumentCaptor<ServiceInterface> registered = ArgumentCaptor.forClass(ServiceInterface.class);
        verify(spyBuilder).service(registered.capture());
        assertInstanceOf(ThrottledServiceInterface.class, registered.getValue());
        assertNotSame(testService, registered.getValue(), "the raw service must be wrapped, not registered as-is");
    }

    @Test
    @DisplayName("registerGrpcService wraps a ThrottleSpec service with a weigher in the weighted decorator")
    void registerGrpcService_weightedThrottleSpec_wrapsInWeightedDecorator() {
        final ServiceInterface testService = new TestWeightedService(
                Map.of(
                        new MethodWeight("method", WeightClass.STANDARD), new PerClientThrottleSettings(10, 5, 3, 0),
                        new MethodWeight("method", WeightClass.HEAVY), new PerClientThrottleSettings(2, 1, 1, 0)),
                Map.of(WeightClass.STANDARD, 100, WeightClass.HEAVY, 10));
        final PbjRouting.Builder spyBuilder = injectGrpcBuilderSpy(CONSUMER_PORT);

        serviceBuilder.registerGrpcService(CONSUMER_PORT, testService);

        final ArgumentCaptor<ServiceInterface> registered = ArgumentCaptor.forClass(ServiceInterface.class);
        verify(spyBuilder).service(registered.capture());
        assertInstanceOf(WeightedThrottledServiceInterface.class, registered.getValue());
        assertEquals(testService.serviceName(), registered.getValue().serviceName());
    }

    @Test
    @DisplayName("registerGrpcService rejects a weighted service with no STANDARD entry and registers nothing")
    void registerGrpcService_weightedThrottleSpecWithoutStandard_throws() {
        final ServiceInterface testService = new TestWeightedService(
                Map.of(new MethodWeight("method", WeightClass.HEAVY), new PerClientThrottleSettings(2, 1, 1, 0)),
                Map.of(WeightClass.STANDARD, 100, WeightClass.HEAVY, 10));
        final PbjRouting.Builder spyBuilder = injectGrpcBuilderSpy(CONSUMER_PORT);

        assertThrows(
                IllegalArgumentException.class, () -> serviceBuilder.registerGrpcService(CONSUMER_PORT, testService));

        verify(spyBuilder, never()).service(any(ServiceInterface.class));
    }

    @Test
    @DisplayName("registerGrpcService registers a ThrottleExempt service as-is, without wrapping")
    void registerGrpcService_throttleExempt_registersRawServiceWithoutWrapping() {
        final ServiceInterface testService = new TestExemptService("TestExemptService");
        final PbjRouting.Builder spyBuilder = injectGrpcBuilderSpy(CONSUMER_PORT);

        serviceBuilder.registerGrpcService(CONSUMER_PORT, testService);

        verify(spyBuilder).service(eq(testService));
    }

    @Test
    @DisplayName(
            "The permit reaper runs about twice per hold limit, tightens for a smaller one, and skips non-reaping services")
    void permitReaperPeriodFollowsSmallestHoldLimit() {
        final java.util.concurrent.ScheduledExecutorService executor =
                mock(java.util.concurrent.ScheduledExecutorService.class);
        final java.util.concurrent.ScheduledFuture<?> firstReaper = mock(java.util.concurrent.ScheduledFuture.class);
        when(executor.scheduleAtFixedRate(
                        org.mockito.ArgumentMatchers.any(),
                        eq(5_000L),
                        eq(5_000L),
                        eq(java.util.concurrent.TimeUnit.MILLISECONDS)))
                .thenAnswer(invocation -> firstReaper);
        final ThreadPoolManager threadPoolManager = mock(ThreadPoolManager.class);
        when(threadPoolManager.createVirtualThreadScheduledExecutor(
                        org.mockito.ArgumentMatchers.anyInt(),
                        org.mockito.ArgumentMatchers.any(),
                        org.mockito.ArgumentMatchers.any()))
                .thenReturn(executor);
        final ServiceBuilderImpl builder = new ServiceBuilderImpl(
                new ServerConfig(0, 0, 0, PUBLISHER_PORT, 0, 0, 0, 0, false, 0, 0),
                Http2Config.builder().build(),
                SocketOptions.builder().build(),
                new GlobalThrottleConfig(1000, 1000, 500, 500, 200, 30, 200, 50, 96_000L, 30, 5),
                new BlockReadBulkheadConfig(50),
                MetricRegistry.builder().build(),
                threadPoolManager);

        builder.registerGrpcService(
                CONSUMER_PORT,
                new TestThrottledService(
                        "TenSecondService",
                        Map.of("method", new PerClientThrottleSettings(10, 5, 3, 10)),
                        Map.of("method", 100)));
        verify(executor)
                .scheduleAtFixedRate(
                        org.mockito.ArgumentMatchers.any(),
                        eq(5_000L),
                        eq(5_000L),
                        eq(java.util.concurrent.TimeUnit.MILLISECONDS));

        // A non-reaping service must not touch the reaper schedule.
        builder.registerGrpcService(
                CONSUMER_PORT,
                new TestThrottledService(
                        "NeverReapsService",
                        Map.of("method", new PerClientThrottleSettings(10, 5, 3)),
                        Map.of("method", 100)));
        org.mockito.Mockito.verify(firstReaper, never()).cancel(org.mockito.ArgumentMatchers.anyBoolean());

        // A service with a smaller hold limit tightens the period: the old schedule is cancelled.
        builder.registerGrpcService(
                CONSUMER_PORT,
                new TestThrottledService(
                        "TwoSecondService",
                        Map.of("method", new PerClientThrottleSettings(10, 5, 3, 2)),
                        Map.of("method", 100)));
        verify(firstReaper).cancel(false);
        verify(executor)
                .scheduleAtFixedRate(
                        org.mockito.ArgumentMatchers.any(),
                        eq(1_000L),
                        eq(1_000L),
                        eq(java.util.concurrent.TimeUnit.MILLISECONDS));
    }

    @Test
    @DisplayName("A periodic pass skips a throwing service, still visits the rest, and keeps working on the next run")
    void runOnEachServiceSurvivesAThrowingService() {
        final java.util.concurrent.atomic.AtomicInteger healthyVisits = new java.util.concurrent.atomic.AtomicInteger();
        final StaleClientSweepable failing = new FixedSweepable(() -> {
            throw new IllegalStateException("simulated sweep failure");
        });
        final StaleClientSweepable healthy = new FixedSweepable(() -> {
            healthyVisits.incrementAndGet();
            return 3;
        });
        final List<StaleClientSweepable> services = List.of(failing, healthy, healthy);

        // Two runs stand in for two scheduler ticks: neither may throw, and both must reach every healthy service.
        for (int run = 1; run <= 2; run++) {
            assertEquals(
                    6, ServiceBuilderImpl.runOnEachService(services, service -> service.sweepStaleClients(0L), "Test"));
        }
        assertEquals(4, healthyVisits.get());
    }

    /// A [StaleClientSweepable] whose every pass returns, or throws from, the same supplier.
    private record FixedSweepable(java.util.function.IntSupplier result) implements StaleClientSweepable {
        @Override
        public int sweepStaleClients(final long nowNanos) {
            return result.getAsInt();
        }

        @Override
        public int reapExpiredPermits(final long nowNanos) {
            return result.getAsInt();
        }

        @Override
        public int smallestPermitHoldSeconds() {
            return 0;
        }
    }

    /// A hand-written [ServiceInterface] + [ThrottleSpec] test double, not a Mockito
    /// `extraInterfaces` mock, since the generated mock would live in `ServiceInterface`'s own
    /// module (`com.hedera.pbj.runtime`), which doesn't read `org.hiero.block.node.spi` and so can't
    /// implement `ThrottleSpec` across that module boundary.
    private static final class TestThrottledService implements ServiceInterface, ThrottleSpec {
        private final String serviceName;
        private final Map<String, PerClientThrottleSettings> perClientSettings;
        private final Map<String, Integer> globalConcurrencyCeilings;

        TestThrottledService(
                final String serviceName,
                final Map<String, PerClientThrottleSettings> perClientSettings,
                final Map<String, Integer> globalConcurrencyCeilings) {
            this.serviceName = serviceName;
            this.perClientSettings = perClientSettings;
            this.globalConcurrencyCeilings = globalConcurrencyCeilings;
        }

        @Override
        public String serviceName() {
            return serviceName;
        }

        @Override
        public String fullName() {
            return serviceName;
        }

        @Override
        public List<Method> methods() {
            return List.of();
        }

        @Override
        public com.hedera.pbj.runtime.grpc.Pipeline<? super com.hedera.pbj.runtime.io.buffer.Bytes> open(
                final Method method,
                final RequestOptions opts,
                final com.hedera.pbj.runtime.grpc.Pipeline<? super com.hedera.pbj.runtime.io.buffer.Bytes> responses) {
            throw new UnsupportedOperationException("not exercised by these registration-only tests");
        }

        @Override
        public Map<String, PerClientThrottleSettings> perClientSettings() {
            return perClientSettings;
        }

        @Override
        public Map<String, Integer> globalConcurrencyCeilings() {
            return globalConcurrencyCeilings;
        }
    }

    /// A [ServiceInterface] + [ThrottleSpec] test double that opts into content-aware weighting; see
    /// [TestThrottledService] for why it is hand-written.
    private static final class TestWeightedService implements ServiceInterface, ThrottleSpec {
        private final Map<MethodWeight, PerClientThrottleSettings> settings;
        private final Map<WeightClass, Integer> ceilings;

        TestWeightedService(
                final Map<MethodWeight, PerClientThrottleSettings> settings, final Map<WeightClass, Integer> ceilings) {
            this.settings = settings;
            this.ceilings = ceilings;
        }

        @Override
        public String serviceName() {
            return "WeightedTestService";
        }

        @Override
        public String fullName() {
            return "test.WeightedTestService";
        }

        @Override
        public List<Method> methods() {
            return List.of();
        }

        @Override
        public Pipeline<? super Bytes> open(
                final Method method, final RequestOptions opts, final Pipeline<? super Bytes> responses) {
            throw new UnsupportedOperationException("not exercised by these registration-only tests");
        }

        @Override
        public Optional<ContentAwareWeigher> weigher() {
            return Optional.of((method, bytes) -> WeightClass.STANDARD);
        }

        @Override
        public Map<MethodWeight, PerClientThrottleSettings> weightedPerClientSettings() {
            return settings;
        }

        @Override
        public Map<WeightClass, Integer> weightedGlobalConcurrencyCeilings() {
            return ceilings;
        }
    }

    /// A hand-written [ServiceInterface] + [ThrottleExempt] test double; see
    /// [TestThrottledService] for why this isn't a Mockito `extraInterfaces` mock.
    private static final class TestExemptService implements ServiceInterface, ThrottleExempt {
        private final String serviceName;

        TestExemptService(final String serviceName) {
            this.serviceName = serviceName;
        }

        @Override
        public String serviceName() {
            return serviceName;
        }

        @Override
        public String fullName() {
            return serviceName;
        }

        @Override
        public List<Method> methods() {
            return List.of();
        }

        @Override
        public com.hedera.pbj.runtime.grpc.Pipeline<? super com.hedera.pbj.runtime.io.buffer.Bytes> open(
                final Method method,
                final RequestOptions opts,
                final com.hedera.pbj.runtime.grpc.Pipeline<? super com.hedera.pbj.runtime.io.buffer.Bytes> responses) {
            throw new UnsupportedOperationException("not exercised by these registration-only tests");
        }
    }

    @Test
    @DisplayName("httpRoutingBuilders should return a non-null map")
    void httpRoutingBuilders_shouldReturnBuilder() {
        assertNotNull(serviceBuilder.httpRoutingBuilders(), "HTTP routing builders map should not be null");
    }

    @Test
    @DisplayName("grpcRoutingBuilders should return a non-null map")
    void grpcRoutingBuilders_shouldReturnBuilder() {
        assertNotNull(serviceBuilder.grpcRoutingBuilders(), "GRPC routing builders map should not be null");
    }

    @Test
    @DisplayName("registerHttpService should register a single HTTP service at the given path")
    void registerHttpService_withSingleService() {
        final String path = "/api/test";
        final HttpService mockService = mock(HttpService.class);
        final HttpRouting.Builder spyBuilder = injectHttpBuilderSpy(CONSUMER_PORT);

        serviceBuilder.registerHttpService(path, CONSUMER_PORT, mockService);

        verify(spyBuilder).register(eq(path), eq(mockService));
    }

    @Test
    @DisplayName("registerHttpService should register multiple HTTP services at the given path")
    void registerHttpService_withMultipleServices() {
        final String path = "/api/test";
        final HttpService mockService1 = mock(HttpService.class);
        final HttpService mockService2 = mock(HttpService.class);
        final HttpService mockService3 = mock(HttpService.class);
        final HttpRouting.Builder spyBuilder = injectHttpBuilderSpy(CONSUMER_PORT);

        serviceBuilder.registerHttpService(path, CONSUMER_PORT, mockService1, mockService2, mockService3);

        verify(spyBuilder).register(eq(path), eq(mockService1), eq(mockService2), eq(mockService3));
    }

    @Test
    @DisplayName("registerHttpService should handle empty service array")
    void registerHttpService_withEmptyServices() {
        final String path = "/api/test";
        final HttpService[] emptyServices = new HttpService[0];
        final HttpRouting.Builder spyBuilder = injectHttpBuilderSpy(CONSUMER_PORT);

        serviceBuilder.registerHttpService(path, CONSUMER_PORT, emptyServices);

        verify(spyBuilder).register(eq(path), eq(emptyServices));
    }

    @Test
    @DisplayName("registerGrpcService warns about a service that is neither throttled nor exempt")
    void registerGrpcService_unthrottledService_logsWarning() {
        final WarningRecordingHandler warnings = new WarningRecordingHandler();
        final Logger logger = Logger.getLogger(ServiceBuilderImpl.class.getName());
        logger.addHandler(warnings);
        try {
            serviceBuilder.registerGrpcService(CONSUMER_PORT, mock(ServiceInterface.class));
        } finally {
            logger.removeHandler(warnings);
        }

        assertEquals(1, warnings.countContaining("NOT throttled"));
    }

    @Test
    @DisplayName("registerGrpcService should register a GRPC service")
    void registerGrpcService_shouldRegisterService() {
        final ServiceInterface mockService = mock(ServiceInterface.class);
        final PbjRouting.Builder spyBuilder = injectGrpcBuilderSpy(CONSUMER_PORT);

        serviceBuilder.registerGrpcService(CONSUMER_PORT, mockService);

        verify(spyBuilder).service(eq(mockService));
    }

    @SuppressWarnings("DataFlowIssue")
    @Test
    @DisplayName("registerGrpcService should throw NullPointerException when passed null")
    void registerGrpcService_shouldThrowNPEForNullService() {
        assertThrows(
                NullPointerException.class,
                () -> serviceBuilder.registerGrpcService(CONSUMER_PORT, null),
                "registerGrpcService should throw NullPointerException when passed null");
    }

    @Test
    @DisplayName("Multiple HTTP service registrations on the same port should be correctly handled")
    void multipleHttpRegistrations_shouldBeHandledCorrectly() {
        final String path1 = "/api/test1";
        final String path2 = "/api/test2";
        final HttpService mockService1 = mock(HttpService.class);
        final HttpService mockService2 = mock(HttpService.class);
        final HttpRouting.Builder spyBuilder = injectHttpBuilderSpy(CONSUMER_PORT);

        serviceBuilder.registerHttpService(path1, CONSUMER_PORT, mockService1);
        serviceBuilder.registerHttpService(path2, CONSUMER_PORT, mockService2);

        verify(spyBuilder).register(eq(path1), eq(mockService1));
        verify(spyBuilder).register(eq(path2), eq(mockService2));
    }

    @Test
    @DisplayName("Multiple GRPC service registrations on the same port should be correctly handled")
    void multipleGrpcRegistrations_shouldBeHandledCorrectly() {
        final ServiceInterface mockService1 = mock(ServiceInterface.class);
        final ServiceInterface mockService2 = mock(ServiceInterface.class);
        final PbjRouting.Builder spyBuilder = injectGrpcBuilderSpy(CONSUMER_PORT);

        serviceBuilder.registerGrpcService(CONSUMER_PORT, mockService1);
        serviceBuilder.registerGrpcService(CONSUMER_PORT, mockService2);

        verify(spyBuilder).service(eq(mockService1));
        verify(spyBuilder).service(eq(mockService2));
    }

    @Test
    @DisplayName("httpRoutingBuilders should return non-null map")
    void httpRoutingBuilders_returnsNonNullMap() {
        assertNotNull(serviceBuilder.httpRoutingBuilders());
    }

    @Test
    @DisplayName("grpcRoutingBuilders should return non-null map")
    void grpcRoutingBuilders_returnsNonNullMap() {
        assertNotNull(serviceBuilder.grpcRoutingBuilders());
    }

    @Test
    @DisplayName("registerHttpService creates an entry keyed by the given port")
    void registerHttpService_createsEntry() {
        final HttpService mockService = mock(HttpService.class);

        serviceBuilder.registerHttpService("/api/test", CONSUMER_PORT, mockService);

        assertNotNull(serviceBuilder.httpRoutingBuilders().get(CONSUMER_PORT));
    }

    @Test
    @DisplayName("registerGrpcService creates an entry keyed by the given port")
    void registerGrpcService_createsEntry() {
        final ServiceInterface mockService = mock(ServiceInterface.class);

        serviceBuilder.registerGrpcService(PUBLISHER_PORT, mockService);

        assertNotNull(serviceBuilder.grpcRoutingBuilders().get(PUBLISHER_PORT));
    }

    @Test
    @DisplayName("registerGrpcService on publisher port does not populate consumer port")
    void registerGrpcService_publisherPort_doesNotPopulateConsumerPort() {
        final ServiceInterface mockService = mock(ServiceInterface.class);

        serviceBuilder.registerGrpcService(PUBLISHER_PORT, mockService);

        assertTrue(serviceBuilder.grpcRoutingBuilders().containsKey(PUBLISHER_PORT));
        assertFalse(serviceBuilder.grpcRoutingBuilders().containsKey(CONSUMER_PORT));
    }

    @Test
    @DisplayName("registerGrpcService throws NullPointerException for null service")
    void registerGrpcService_nullService_throwsNPE() {
        assertThrows(NullPointerException.class, () -> serviceBuilder.registerGrpcService(CONSUMER_PORT, null));
    }

    @Test
    @DisplayName("Multiple gRPC registrations on the same port reuse the same builder instance")
    void multipleGrpcRegistrations_samePort_reuseBuilder() {
        final ServiceInterface mockService1 = mock(ServiceInterface.class);
        final ServiceInterface mockService2 = mock(ServiceInterface.class);

        serviceBuilder.registerGrpcService(CONSUMER_PORT, mockService1);
        final PbjRouting.Builder builderAfterFirst =
                serviceBuilder.grpcRoutingBuilders().get(CONSUMER_PORT);

        serviceBuilder.registerGrpcService(CONSUMER_PORT, mockService2);
        final PbjRouting.Builder builderAfterSecond =
                serviceBuilder.grpcRoutingBuilders().get(CONSUMER_PORT);

        assertSame(builderAfterFirst, builderAfterSecond, "Same port should reuse the same routing builder");
    }

    @Test
    @DisplayName("Multiple HTTP registrations on the same port reuse the same builder instance")
    void multipleHttpRegistrations_reuseBuilder() {
        final HttpService mockService1 = mock(HttpService.class);
        final HttpService mockService2 = mock(HttpService.class);

        serviceBuilder.registerHttpService("/a", CONSUMER_PORT, mockService1);
        final HttpRouting.Builder builderAfterFirst =
                serviceBuilder.httpRoutingBuilders().get(CONSUMER_PORT);

        serviceBuilder.registerHttpService("/b", CONSUMER_PORT, mockService2);
        final HttpRouting.Builder builderAfterSecond =
                serviceBuilder.httpRoutingBuilders().get(CONSUMER_PORT);

        assertSame(builderAfterFirst, builderAfterSecond, "Same port should reuse the same routing builder");
    }

    @Test
    @DisplayName("gRPC registrations on different ports yield independent builders")
    void grpcRegistrations_differentPorts_haveIndependentBuilders() {
        final ServiceInterface mockService = mock(ServiceInterface.class);

        serviceBuilder.registerGrpcService(PUBLISHER_PORT, mockService);
        serviceBuilder.registerGrpcService(CONSUMER_PORT, mockService);

        assertNotSame(
                serviceBuilder.grpcRoutingBuilders().get(PUBLISHER_PORT),
                serviceBuilder.grpcRoutingBuilders().get(CONSUMER_PORT),
                "Different ports must use independent routing builders");
    }

    @Test
    @DisplayName("null port for registerGrpcService resolves to default port")
    void registerGrpcService_nullPort_resolvesToDefault() {
        final ServiceInterface mockService = mock(ServiceInterface.class);

        serviceBuilder.registerGrpcService(null, mockService);

        assertNotNull(
                serviceBuilder.grpcRoutingBuilders().get(PUBLISHER_PORT), "null port must resolve to default port");
        assertFalse(serviceBuilder.grpcRoutingBuilders().containsKey(CONSUMER_PORT));
    }

    @Test
    @DisplayName("null port for registerHttpService resolves to default port")
    void registerHttpService_nullPort_resolvesToDefault() {
        final HttpService mockService = mock(HttpService.class);

        serviceBuilder.registerHttpService("/api/test", null, mockService);

        assertNotNull(
                serviceBuilder.httpRoutingBuilders().get(PUBLISHER_PORT), "null port must resolve to default port");
        assertFalse(serviceBuilder.httpRoutingBuilders().containsKey(CONSUMER_PORT));
    }

    @Test
    @DisplayName("gRPC service registered on a custom port gets its own builder")
    void registerGrpcService_customPort_getsOwnBuilder() {
        final ServiceInterface mockService = mock(ServiceInterface.class);

        serviceBuilder.registerGrpcService(PUBLISHER_PORT, mockService);
        serviceBuilder.registerGrpcService(CUSTOM_PORT, mockService);

        assertNotNull(serviceBuilder.grpcRoutingBuilders().get(CUSTOM_PORT));
        assertNotSame(
                serviceBuilder.grpcRoutingBuilders().get(PUBLISHER_PORT),
                serviceBuilder.grpcRoutingBuilders().get(CUSTOM_PORT),
                "Custom port must have its own independent routing builder");
    }

    private HttpRouting.Builder injectHttpBuilderSpy(final int port) {
        try {
            final java.lang.reflect.Field field = ServiceBuilderImpl.class.getDeclaredField("httpBuilders");
            field.setAccessible(true);
            @SuppressWarnings("unchecked")
            final Map<Integer, HttpRouting.Builder> map = (Map<Integer, HttpRouting.Builder>) field.get(serviceBuilder);
            final HttpRouting.Builder spyBuilder = spy(HttpRouting.builder());
            map.put(port, spyBuilder);
            return spyBuilder;
        } catch (final Exception e) {
            fail("Failed to inject HTTP builder spy: " + e.getMessage());
            throw new AssertionError("unreachable");
        }
    }

    private PbjRouting.Builder injectGrpcBuilderSpy(final int port) {
        try {
            final java.lang.reflect.Field field = ServiceBuilderImpl.class.getDeclaredField("grpcBuilders");
            field.setAccessible(true);
            @SuppressWarnings("unchecked")
            final Map<Integer, PbjRouting.Builder> map = (Map<Integer, PbjRouting.Builder>) field.get(serviceBuilder);
            final PbjRouting.Builder spyBuilder = spy(PbjRouting.builder());
            map.put(port, spyBuilder);
            return spyBuilder;
        } catch (final Exception e) {
            fail("Failed to inject gRPC builder spy: " + e.getMessage());
            throw new AssertionError("unreachable");
        }
    }

    @Test
    @DisplayName("applyListenerReceiveBuffer sets SO_RCVBUF on the listening socket")
    void applyListenerReceiveBuffer_setsListenerReceiveBuffer() {
        final int receiveBufferSize = 8_388_608;
        final SocketOptions socketOptions = SocketOptions.builder()
                .socketReceiveBufferSize(receiveBufferSize)
                .build();
        final ListenerConfig.Builder listener = ListenerConfig.builder();

        ServiceBuilderImpl.applyListenerReceiveBuffer(listener, socketOptions);

        assertEquals(
                receiveBufferSize,
                listener.listenerSocketOptions().get(StandardSocketOptions.SO_RCVBUF),
                "the listener must carry the receive buffer so accepted connections inherit it at the handshake");
    }

    @Test
    @DisplayName("applyListenerReceiveBuffer leaves the listener alone when no receive buffer is configured")
    void applyListenerReceiveBuffer_withoutReceiveBuffer_leavesListenerUnchanged() {
        final ListenerConfig.Builder listener = ListenerConfig.builder();

        ServiceBuilderImpl.applyListenerReceiveBuffer(
                listener, SocketOptions.builder().build());

        assertFalse(
                listener.listenerSocketOptions().containsKey(StandardSocketOptions.SO_RCVBUF),
                "without a configured size the kernel default must stay in place");
    }

    @Test
    @DisplayName("applyListenerReceiveBuffer never sets SO_SNDBUF, which a server socket rejects")
    void applyListenerReceiveBuffer_withSendBuffer_leavesListenerSendBufferUnset() {
        final ListenerConfig.Builder listener = ListenerConfig.builder();

        ServiceBuilderImpl.applyListenerReceiveBuffer(
                listener,
                SocketOptions.builder().socketSendBufferSize(8_388_608).build());

        assertFalse(
                listener.listenerSocketOptions().containsKey(StandardSocketOptions.SO_SNDBUF),
                "ServerSocketChannel throws UnsupportedOperationException for SO_SNDBUF, failing the listener bind");
    }

    @Test
    @DisplayName("a named Http2Config is the only HTTP/2 protocol config on the default listener")
    void buildWebServer_namedHttp2Config_isOnlyHttp2ConfigOnDefaultListener() {
        final ServiceBuilderImpl builder = newServiceBuilderWithNamedHttp2Config();

        final WebServerConfig webServerConfig = builder.buildWebServer(Set.of(PUBLISHER_PORT), Map.of())
                .serverCreated()
                .prototype();

        assertEquals(
                1,
                countHttp2Configs(webServerConfig.protocols()),
                "Helidon must not append a discovered default Http2Config behind ours");
    }

    @Test
    @DisplayName("a named Http2Config is the only HTTP/2 protocol config on an additional port's listener")
    void buildWebServer_namedHttp2Config_isOnlyHttp2ConfigOnNamedListener() {
        final ServiceBuilderImpl builder = newServiceBuilderWithNamedHttp2Config();
        final Set<Integer> ports = new LinkedHashSet<>(List.of(PUBLISHER_PORT, CONSUMER_PORT));

        final WebServerConfig webServerConfig =
                builder.buildWebServer(ports, Map.of()).serverCreated().prototype();

        assertEquals(
                1,
                countHttp2Configs(
                        webServerConfig.sockets().get("port-" + CONSUMER_PORT).protocols()),
                "Helidon must not append a discovered default Http2Config behind ours");
    }

    private static ServiceBuilderImpl newServiceBuilderWithNamedHttp2Config() {
        final Http2Config http2Config = Http2Config.builder()
                .name(WebServerHttp2Config.HELIDON_PROTOCOL_CONFIG_NAME)
                .build();
        final ServerConfig serverConfig =
                new ServerConfig(1_048_576, 32_768, 32_768, PUBLISHER_PORT, 0, 1_000, 1, 1, true, 1_024, 32);
        final GlobalThrottleConfig globalThrottleConfig =
                new GlobalThrottleConfig(1000, 1000, 500, 500, 200, 30, 200, 50, 96_000L, 30, 5);
        final BlockReadBulkheadConfig blockReadBulkheadConfig = new BlockReadBulkheadConfig(50);
        final MetricRegistry metricRegistry = MetricRegistry.builder().build();
        return new ServiceBuilderImpl(
                serverConfig,
                http2Config,
                SocketOptions.builder().build(),
                globalThrottleConfig,
                blockReadBulkheadConfig,
                metricRegistry,
                mock(ThreadPoolManager.class));
    }

    private static long countHttp2Configs(final List<ProtocolConfig> protocols) {
        long count = 0;
        for (final ProtocolConfig protocol : protocols) {
            if (protocol instanceof Http2Config) {
                count++;
            }
        }
        return count;
    }

    /** Records the messages of WARNING and more severe log records. */
    private static final class WarningRecordingHandler extends Handler {
        private final List<String> messages = new CopyOnWriteArrayList<>();

        @Override
        public void publish(final LogRecord record) {
            if (record.getLevel().intValue() >= Level.WARNING.intValue()) {
                messages.add(record.getMessage());
            }
        }

        @Override
        public void flush() {
            // Nothing is buffered.
        }

        @Override
        public void close() {
            // Nothing to release.
        }

        private long countContaining(final String text) {
            return messages.stream().filter(message -> message.contains(text)).count();
        }
    }
}
