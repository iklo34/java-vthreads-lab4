package ua.kpi.comsys.vthreads;

import java.lang.management.ManagementFactory;
import java.lang.management.ThreadMXBean;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;

/**
 * Навантажувальний бенчмарк трьох моделей.
 *
 * <p>Для кожної моделі виконується:
 * <ol>
 *   <li>фаза розігріву: {@code warmup} запитів (за замовчуванням 1 000) для прогріву JIT;</li>
 *   <li>фаза виконання: {@code requests} одночасних запитів (за замовчуванням 10 000);</li>
 *   <li>фіксація метрик: throughput (ops/sec), latency p50/p95/p99, пікова кількість
 *       платформних потоків ({@code ThreadMXBean.getPeakThreadCount()}) і використання heap
 *       ({@code (totalMemory - freeMemory) / (1024 * 1024)}).</li>
 * </ol>
 *
 * <p>Навантаження генерує однаковий для всіх моделей клієнт: кожен із {@code requests}
 * запитів подається з окремого віртуального потоку, тобто імітує окремого одночасного
 * клієнта. Різниця між моделями — лише в тому, як сервіс виконує виклики реплік.
 *
 * <p>Запуск: {@code ./gradlew run} або {@code ./gradlew run --args="<requests> <warmup> <poolSize>"}.
 */
public final class PerformanceBenchmarkMain {

    private static final int DEFAULT_REQUESTS = 10_000;
    private static final int DEFAULT_WARMUP = 1_000;
    /**
     * Розмір пулу платформних потоків для моделей 1 і 2 у бенчмарку. Зі 100 потоками повний
     * прогін триває кілька хвилин; з 10 потоками — близько 25 хвилин (задається третім аргументом).
     */
    private static final int DEFAULT_POOL_SIZE = 100;
    private static final String[] METRIC_TYPES = {"TEMPERATURE", "HUMIDITY", "PRESSURE", "VOLTAGE"};

    private PerformanceBenchmarkMain() {
    }

    public static void main(String[] args) throws InterruptedException {
        int requests = args.length > 0 ? parsePositive(args[0], "requests") : DEFAULT_REQUESTS;
        int warmup = args.length > 1 ? parsePositive(args[1], "warmup") : DEFAULT_WARMUP;
        int poolSize = args.length > 2 ? parsePositive(args[2], "poolSize") : DEFAULT_POOL_SIZE;

        System.out.printf(Locale.ROOT, "Java %s, %d CPU cores, max heap %d MB%n",
                Runtime.version(), Runtime.getRuntime().availableProcessors(),
                Runtime.getRuntime().maxMemory() / (1024 * 1024));
        System.out.printf(Locale.ROOT,
                "Warm-up: %,d requests, execution: %,d concurrent requests per model, platform pool size: %d%n%n",
                warmup, requests, poolSize);

        List<Supplier<AbstractTelemetryAggregator>> models = List.of(
                () -> new ThreadPoolTelemetryAggregator(SimulatedReplica.defaultReplicas(), poolSize),
                () -> new CompletableFutureTelemetryAggregator(SimulatedReplica.defaultReplicas(), poolSize),
                VirtualThreadTelemetryAggregator::new);

        List<BenchmarkResult> results = new ArrayList<>();
        for (Supplier<AbstractTelemetryAggregator> model : models) {
            try (AbstractTelemetryAggregator aggregator = model.get()) {
                results.add(benchmark(aggregator, warmup, requests));
            }
        }
        printSummary(results);
    }

    private static BenchmarkResult benchmark(AbstractTelemetryAggregator aggregator, int warmup, int requests)
            throws InterruptedException {
        String name = aggregator.modelName();
        System.out.printf("=== %s ===%n", name);

        long warmupStart = System.nanoTime();
        runPhase(aggregator, warmup);
        System.out.printf(Locale.ROOT, "Warm-up finished in %.1f s%n", seconds(System.nanoTime() - warmupStart));

        System.gc();
        Thread.sleep(200);

        ThreadMXBean threads = ManagementFactory.getThreadMXBean();
        threads.resetPeakThreadCount();
        long startedBefore = threads.getTotalStartedThreadCount();

        try (ResourceSampler sampler = ResourceSampler.start()) {
            PhaseStats stats = runPhase(aggregator, requests);

            BenchmarkResult result = new BenchmarkResult(
                    name,
                    stats,
                    threads.getPeakThreadCount(),
                    threads.getTotalStartedThreadCount() - startedBefore,
                    usedHeapMb(),
                    sampler.peakHeapMb());
            printResult(result);
            return result;
        }
    }

    /** Запускає {@code count} одночасних запитів і чекає завершення всіх. */
    private static PhaseStats runPhase(NetworkTelemetryAggregator aggregator, int count) {
        long[] latenciesNanos = new long[count];
        AtomicInteger failed = new AtomicInteger();

        long start = System.nanoTime();
        try (ExecutorService clients = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int i = 0; i < count; i++) {
                int requestId = i;
                clients.submit(() -> {
                    long requestStart = System.nanoTime();
                    try {
                        aggregator.fetchFastestMetric(queryFor(requestId));
                    } catch (TelemetryUnavailableException e) {
                        failed.incrementAndGet();
                    } finally {
                        latenciesNanos[requestId] = System.nanoTime() - requestStart;
                    }
                });
            }
        }
        long wallNanos = System.nanoTime() - start;
        return new PhaseStats(count, failed.get(), wallNanos, latenciesNanos);
    }

    private static SensorQuery queryFor(int requestId) {
        String deviceId = String.format(Locale.ROOT, "DEV-%06d", requestId % 1_000_000);
        return new SensorQuery(deviceId, METRIC_TYPES[requestId % METRIC_TYPES.length]);
    }

    private static void printResult(BenchmarkResult r) {
        PhaseStats s = r.stats();
        System.out.printf(Locale.ROOT, "Total time:          %.2f s%n", seconds(s.wallNanos()));
        System.out.printf(Locale.ROOT, "Throughput:          %.1f ops/sec%n", s.throughput());
        System.out.printf(Locale.ROOT, "Latency p50/p95/p99: %d / %d / %d ms%n",
                s.percentileMs(50), s.percentileMs(95), s.percentileMs(99));
        System.out.printf(Locale.ROOT, "Failed requests:     %d%n", s.failed());
        System.out.printf(Locale.ROOT, "Peak thread count:   %d (platform threads started during phase: %d)%n",
                r.peakThreads(), r.startedThreads());
        System.out.printf(Locale.ROOT, "Heap usage:          %d MB (peak sampled: %d MB)%n%n",
                r.heapMb(), r.peakHeapMb());
    }

    private static void printSummary(List<BenchmarkResult> results) {
        String format = "| %-24s | %10s | %12s | %8s | %8s | %8s | %11s | %9s |%n";
        System.out.println("=== Summary ===");
        System.out.printf(Locale.ROOT, format,
                "Model", "Total, s", "ops/sec", "p50, ms", "p95, ms", "p99, ms", "Peak thr.", "Heap, MB");
        System.out.printf(Locale.ROOT, format,
                "-".repeat(24), "-".repeat(10), "-".repeat(12), "-".repeat(8), "-".repeat(8), "-".repeat(8),
                "-".repeat(11), "-".repeat(9));
        for (BenchmarkResult r : results) {
            PhaseStats s = r.stats();
            System.out.printf(Locale.ROOT, format,
                    r.model(),
                    String.format(Locale.ROOT, "%.2f", seconds(s.wallNanos())),
                    String.format(Locale.ROOT, "%.1f", s.throughput()),
                    s.percentileMs(50), s.percentileMs(95), s.percentileMs(99),
                    r.peakThreads(), r.heapMb());
        }
    }

    private static long usedHeapMb() {
        Runtime runtime = Runtime.getRuntime();
        return (runtime.totalMemory() - runtime.freeMemory()) / (1024 * 1024);
    }

    private static double seconds(long nanos) {
        return nanos / 1_000_000_000.0;
    }

    private static int parsePositive(String value, String name) {
        try {
            int parsed = Integer.parseInt(value);
            if (parsed > 0) {
                return parsed;
            }
        } catch (NumberFormatException ignored) {
            // повідомлення нижче
        }
        throw new IllegalArgumentException(name + " must be a positive integer, got: " + value);
    }

    record PhaseStats(int requests, int failed, long wallNanos, long[] latenciesNanos) {

        PhaseStats {
            latenciesNanos = latenciesNanos.clone();
            Arrays.sort(latenciesNanos);
        }

        double throughput() {
            return (requests - failed) / seconds(wallNanos);
        }

        /** Перцентиль за методом найближчого рангу. */
        long percentileMs(int percentile) {
            int rank = (int) Math.ceil(percentile / 100.0 * latenciesNanos.length);
            int index = Math.clamp(rank - 1, 0, latenciesNanos.length - 1);
            return TimeUnit.NANOSECONDS.toMillis(latenciesNanos[index]);
        }
    }

    record BenchmarkResult(String model, PhaseStats stats, int peakThreads, long startedThreads,
                           long heapMb, long peakHeapMb) {
    }

    /** Фоновий потік, що кожні 10 мс фіксує максимальне використання heap під час фази. */
    private static final class ResourceSampler implements AutoCloseable {
        private final AtomicBoolean running = new AtomicBoolean(true);
        private final AtomicLong peakHeapMb = new AtomicLong();
        private final Thread thread;

        private ResourceSampler() {
            thread = Thread.ofPlatform().daemon().name("resource-sampler").unstarted(this::sample);
        }

        static ResourceSampler start() {
            ResourceSampler sampler = new ResourceSampler();
            sampler.thread.start();
            return sampler;
        }

        private void sample() {
            while (running.get()) {
                peakHeapMb.accumulateAndGet(usedHeapMb(), Math::max);
                try {
                    Thread.sleep(10);
                } catch (InterruptedException e) {
                    return;
                }
            }
        }

        long peakHeapMb() {
            return Math.max(peakHeapMb.get(), usedHeapMb());
        }

        @Override
        public void close() {
            running.set(false);
            thread.interrupt();
            try {
                thread.join();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }
}
