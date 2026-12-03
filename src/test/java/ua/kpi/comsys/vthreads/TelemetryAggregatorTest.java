package ua.kpi.comsys.vthreads;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import java.util.function.Function;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Однакові сценарії для всіх трьох реалізацій {@link NetworkTelemetryAggregator}.
 */
class TelemetryAggregatorTest {

    private static final SensorQuery VALID_QUERY = new SensorQuery("DEV-IOT01", "TEMPERATURE");

    enum Model {
        THREAD_POOL(replicas -> new ThreadPoolTelemetryAggregator(replicas, 10)),
        COMPLETABLE_FUTURE(replicas -> new CompletableFutureTelemetryAggregator(replicas, 10)),
        VIRTUAL_THREADS(VirtualThreadTelemetryAggregator::new);

        private final Function<List<SimulatedReplica>, AbstractTelemetryAggregator> factory;

        Model(Function<List<SimulatedReplica>, AbstractTelemetryAggregator> factory) {
            this.factory = factory;
        }

        AbstractTelemetryAggregator create(List<SimulatedReplica> replicas) {
            return factory.apply(replicas);
        }
    }

    private static SimulatedReplica replica(String name, long latencyMs) {
        return new SimulatedReplica(name, Duration.ofMillis(latencyMs), Duration.ofMillis(latencyMs), 0.0);
    }

    private static SimulatedReplica failingReplica(String name, long latencyMs) {
        return new SimulatedReplica(name, Duration.ofMillis(latencyMs), Duration.ofMillis(latencyMs), 1.0);
    }

    private static void awaitCondition(BooleanSupplier condition, String message) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError(message);
            }
            Thread.sleep(5);
        }
    }

    // ---------- Кроки 2–5: паралельне опитування і звіт ----------

    @ParameterizedTest
    @EnumSource(Model.class)
    @Timeout(3)
    void returnsPingOfFastestReplica(Model model) {
        List<SimulatedReplica> replicas = List.of(
                replica("Replica-A", 400), replica("Replica-B", 30), replica("Replica-C", 400));

        try (AbstractTelemetryAggregator aggregator = model.create(replicas)) {
            TelemetryReport report = aggregator.fetchFastestMetric(VALID_QUERY);

            assertEquals("Replica-B", report.fastestPing().replicaNode());
            assertEquals("DEV-IOT01", report.fastestPing().deviceId());
            assertSame(VALID_QUERY, report.query());
            assertTrue(report.totalLatencyMs() >= 30 && report.totalLatencyMs() < 300,
                    "latency should be close to the fastest replica, was " + report.totalLatencyMs());
        }
    }

    @ParameterizedTest
    @EnumSource(Model.class)
    @Timeout(3)
    void traceIdHasRequiredFormatAndIsUnique(Model model) {
        try (AbstractTelemetryAggregator aggregator = model.create(
                List.of(replica("Replica-A", 1), replica("Replica-B", 1), replica("Replica-C", 1)))) {

            String first = aggregator.fetchFastestMetric(VALID_QUERY).traceId();
            String second = aggregator.fetchFastestMetric(VALID_QUERY).traceId();

            assertTrue(first.startsWith("TRACE-IOT-"), first);
            UUID.fromString(first.substring("TRACE-IOT-".length()));
            assertFalse(first.equals(second), "traceId must be unique per request");
        }
    }

    @ParameterizedTest
    @EnumSource(Model.class)
    @Timeout(3)
    void cancelsSlowerReplicasAfterFirstResponse(Model model) throws InterruptedException {
        SimulatedReplica slowA = replica("Replica-A", 1_500);
        SimulatedReplica fastB = replica("Replica-B", 20);
        SimulatedReplica slowC = replica("Replica-C", 1_500);

        try (AbstractTelemetryAggregator aggregator = model.create(List.of(slowA, fastB, slowC))) {
            long start = System.nanoTime();
            aggregator.fetchFastestMetric(VALID_QUERY);
            long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);

            assertTrue(elapsedMs < 1_000, "must not wait for slow replicas, took " + elapsedMs + " ms");
            awaitCondition(() -> slowA.cancelledCount() == 1 && slowC.cancelledCount() == 1,
                    "slow replicas were not cancelled");
            assertEquals(0, slowA.completedCount());
            assertEquals(0, slowC.completedCount());
            assertEquals(1, fastB.completedCount());
        }
    }

    @ParameterizedTest
    @EnumSource(Model.class)
    @Timeout(3)
    void ignoresFailedReplicaAndReturnsNextSuccessful(Model model) {
        List<SimulatedReplica> replicas = List.of(
                failingReplica("Replica-A", 10), replica("Replica-B", 80), replica("Replica-C", 600));

        try (AbstractTelemetryAggregator aggregator = model.create(replicas)) {
            assertEquals("Replica-B", aggregator.fetchFastestMetric(VALID_QUERY).fastestPing().replicaNode());
        }
    }

    @ParameterizedTest
    @EnumSource(Model.class)
    @Timeout(3)
    void throwsWhenAllReplicasFail(Model model) {
        List<SimulatedReplica> replicas = List.of(
                failingReplica("Replica-A", 10), failingReplica("Replica-B", 20), failingReplica("Replica-C", 30));

        try (AbstractTelemetryAggregator aggregator = model.create(replicas)) {
            TelemetryUnavailableException e = assertThrows(TelemetryUnavailableException.class,
                    () -> aggregator.fetchFastestMetric(VALID_QUERY));
            assertEquals("Replica timeout", e.getCause().getMessage());
        }
    }

    @ParameterizedTest
    @EnumSource(Model.class)
    @Timeout(5)
    void metricValueIsWithinRangeOfMetricType(Model model) {
        try (AbstractTelemetryAggregator aggregator = model.create(
                List.of(replica("Replica-A", 0), replica("Replica-B", 0), replica("Replica-C", 0)))) {

            for (MetricType type : MetricType.values()) {
                for (int i = 0; i < 50; i++) {
                    double value = aggregator.fetchFastestMetric(new SensorQuery("DEV-1234", type.name()))
                            .fastestPing().metricValue();
                    assertTrue(value >= type.min() && value <= type.max(),
                            type + " value out of range: " + value);
                }
            }
        }
    }

    @ParameterizedTest
    @EnumSource(Model.class)
    @Timeout(5)
    void defaultReplicasRespondWithinSpecifiedLatency(Model model) {
        try (AbstractTelemetryAggregator aggregator = model.create(SimulatedReplica.defaultReplicas())) {
            TelemetryReport report = aggregator.fetchFastestMetric(new SensorQuery("DEV-SENSOR99", "VOLTAGE"));

            assertTrue(report.totalLatencyMs() >= 100 && report.totalLatencyMs() < 1_000,
                    "latency " + report.totalLatencyMs());
            assertTrue(List.of("Replica-A", "Replica-B", "Replica-C").contains(report.fastestPing().replicaNode()));
        }
    }

    // ---------- Крок 1: валідація ----------

    @ParameterizedTest
    @EnumSource(Model.class)
    void rejectsInvalidQueriesWithoutCallingReplicas(Model model) {
        SimulatedReplica a = replica("Replica-A", 1);
        SimulatedReplica b = replica("Replica-B", 1);
        SimulatedReplica c = replica("Replica-C", 1);

        List<SensorQuery> invalid = List.of(
                new SensorQuery(null, "TEMPERATURE"),
                new SensorQuery("", "TEMPERATURE"),
                new SensorQuery("DEV-ABC", "TEMPERATURE"),
                new SensorQuery("DEV-ABCDEFGHI", "TEMPERATURE"),
                new SensorQuery("dev-ABCD", "TEMPERATURE"),
                new SensorQuery("DEV-abcd", "TEMPERATURE"),
                new SensorQuery("DEV_ABCD", "TEMPERATURE"),
                new SensorQuery(" DEV-ABCD", "TEMPERATURE"),
                new SensorQuery("DEV-AB CD", "TEMPERATURE"),
                new SensorQuery("DEV-ABCD", null),
                new SensorQuery("DEV-ABCD", ""),
                new SensorQuery("DEV-ABCD", "temperature"),
                new SensorQuery("DEV-ABCD", "WIND"));

        try (AbstractTelemetryAggregator aggregator = model.create(List.of(a, b, c))) {
            assertThrows(IllegalArgumentException.class, () -> aggregator.fetchFastestMetric(null));
            for (SensorQuery query : invalid) {
                assertThrows(IllegalArgumentException.class, () -> aggregator.fetchFastestMetric(query),
                        "expected IllegalArgumentException for " + query);
            }
        }
        assertEquals(0, a.completedCount() + b.completedCount() + c.completedCount());
    }

    @ParameterizedTest
    @EnumSource(Model.class)
    @Timeout(3)
    void acceptsBoundaryDeviceIds(Model model) {
        try (AbstractTelemetryAggregator aggregator = model.create(
                List.of(replica("Replica-A", 0), replica("Replica-B", 0), replica("Replica-C", 0)))) {

            for (String deviceId : List.of("DEV-1234", "DEV-ABCDEFGH", "DEV-IOT01", "DEV-SENSOR99")) {
                assertEquals(deviceId,
                        aggregator.fetchFastestMetric(new SensorQuery(deviceId, "HUMIDITY")).fastestPing().deviceId());
            }
        }
    }

    // ---------- Специфіка моделей ----------

    @Test
    @Timeout(3)
    void virtualThreadsFinishCancelledSubtasksBeforeReturning() {
        SimulatedReplica slowA = replica("Replica-A", 2_000);
        SimulatedReplica slowC = replica("Replica-C", 2_000);
        try (var aggregator = new VirtualThreadTelemetryAggregator(
                List.of(slowA, replica("Replica-B", 10), slowC))) {

            aggregator.fetchFastestMetric(VALID_QUERY);

            // close() executor-а всередині методу дочекався переривання підзадач: витоків немає
            assertEquals(1, slowA.cancelledCount());
            assertEquals(1, slowC.cancelledCount());
        }
    }

    @Test
    @Timeout(10)
    void virtualThreadsHandleThousandsOfConcurrentRequests() {
        int requests = 5_000;
        AtomicInteger succeeded = new AtomicInteger();
        try (var aggregator = new VirtualThreadTelemetryAggregator(
                List.of(replica("Replica-A", 200), replica("Replica-B", 200), replica("Replica-C", 200)))) {

            long start = System.nanoTime();
            try (ExecutorService clients = Executors.newVirtualThreadPerTaskExecutor()) {
                for (int i = 0; i < requests; i++) {
                    clients.submit(() -> {
                        aggregator.fetchFastestMetric(VALID_QUERY);
                        succeeded.incrementAndGet();
                    });
                }
            }
            long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);

            assertEquals(requests, succeeded.get());
            // 5 000 запитів × 3 блокуючі виклики по 200 мс виконуються практично одночасно
            assertTrue(elapsedMs < 5_000, "took " + elapsedMs + " ms");
        }
    }

    @Test
    @Timeout(3)
    void completableFutureAsyncApiReturnsReport() {
        try (var aggregator = new CompletableFutureTelemetryAggregator(
                List.of(replica("Replica-A", 300), replica("Replica-B", 300), replica("Replica-C", 20)), 3)) {

            CompletableFuture<TelemetryReport> future = aggregator.fetchFastestMetricAsync(VALID_QUERY);
            assertFalse(future.isDone(), "async call must not block the caller");
            assertEquals("Replica-C", future.join().fastestPing().replicaNode());

            assertThrows(IllegalArgumentException.class,
                    () -> aggregator.fetchFastestMetricAsync(new SensorQuery("BAD", "VOLTAGE")));
        }
    }

    @Test
    @Timeout(5)
    void platformPoolsTerminateOnClose() {
        new ThreadPoolTelemetryAggregator().close();
        new CompletableFutureTelemetryAggregator().close();

        boolean poolThreadsAlive = Thread.getAllStackTraces().keySet().stream()
                .anyMatch(t -> t.getName().startsWith("replica-pool-") || t.getName().startsWith("cf-pool-"));
        assertFalse(poolThreadsAlive, "pool threads must be terminated after close()");
    }

    @Test
    void modelNamesDescribeModels() {
        try (var pool = new ThreadPoolTelemetryAggregator();
             var futures = new CompletableFutureTelemetryAggregator();
             var virtual = new VirtualThreadTelemetryAggregator()) {
            assertEquals("ThreadPoolExecutor(10)", pool.modelName());
            assertEquals("CompletableFuture(10)", futures.modelName());
            assertEquals("Virtual Threads", virtual.modelName());
        }
    }

    // ---------- Валідація конструкторів ----------

    @Test
    void constructorsRejectInvalidArguments() {
        List<SimulatedReplica> replicas = SimulatedReplica.defaultReplicas();

        assertThrows(IllegalArgumentException.class, () -> new ThreadPoolTelemetryAggregator(replicas, 0));
        assertThrows(IllegalArgumentException.class, () -> new CompletableFutureTelemetryAggregator(replicas, -1));
        assertThrows(IllegalArgumentException.class, () -> new VirtualThreadTelemetryAggregator(List.of()));
        assertThrows(IllegalArgumentException.class, () -> new VirtualThreadTelemetryAggregator(null));

        Duration ms = Duration.ofMillis(1);
        assertThrows(IllegalArgumentException.class, () -> new SimulatedReplica(" ", ms, ms, 0));
        assertThrows(IllegalArgumentException.class, () -> new SimulatedReplica("R", ms.negated(), ms, 0));
        assertThrows(IllegalArgumentException.class, () -> new SimulatedReplica("R", ms.multipliedBy(2), ms, 0));
        assertThrows(IllegalArgumentException.class, () -> new SimulatedReplica("R", ms, ms, 1.5));
    }
}
