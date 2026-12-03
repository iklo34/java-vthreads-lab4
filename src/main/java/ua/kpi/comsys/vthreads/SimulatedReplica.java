package ua.kpi.comsys.vthreads;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Імітація репліки сервера даних: блокуюче мережеве I/O через {@link Thread#sleep}.
 *
 * <p>Затримка обирається випадково в діапазоні [{@code minLatency}, {@code maxLatency}].
 * З імовірністю {@code failureProbability} репліка завершується з
 * {@code RuntimeException("Replica timeout")}. Якщо під час очікування потік перервано
 * (запит скасовано), репліка збільшує лічильник скасувань і пробрасує
 * {@link InterruptedException}.
 */
public class SimulatedReplica {

    public static final Duration DEFAULT_MIN_LATENCY = Duration.ofMillis(100);
    public static final Duration DEFAULT_MAX_LATENCY = Duration.ofMillis(600);

    private final String name;
    private final long minLatencyMs;
    private final long maxLatencyMs;
    private final double failureProbability;
    private final AtomicInteger cancelledCount = new AtomicInteger();
    private final AtomicInteger completedCount = new AtomicInteger();

    public SimulatedReplica(String name, Duration minLatency, Duration maxLatency, double failureProbability) {
        if (name == null || name.isBlank()) {
            throw new IllegalArgumentException("name cannot be null or blank");
        }
        if (minLatency == null || maxLatency == null || minLatency.isNegative() || maxLatency.compareTo(minLatency) < 0) {
            throw new IllegalArgumentException("latency range must satisfy 0 <= min <= max");
        }
        if (failureProbability < 0.0 || failureProbability > 1.0) {
            throw new IllegalArgumentException("failureProbability must be in [0, 1]");
        }
        this.name = name;
        this.minLatencyMs = minLatency.toMillis();
        this.maxLatencyMs = maxLatency.toMillis();
        this.failureProbability = failureProbability;
    }

    /** Три репліки зі специфікації: Replica-A, Replica-B, Replica-C із затримкою 100–600 мс. */
    public static List<SimulatedReplica> defaultReplicas() {
        return List.of(
                new SimulatedReplica("Replica-A", DEFAULT_MIN_LATENCY, DEFAULT_MAX_LATENCY, 0.0),
                new SimulatedReplica("Replica-B", DEFAULT_MIN_LATENCY, DEFAULT_MAX_LATENCY, 0.0),
                new SimulatedReplica("Replica-C", DEFAULT_MIN_LATENCY, DEFAULT_MAX_LATENCY, 0.0));
    }

    public String name() {
        return name;
    }

    /** Скільки запитів до цієї репліки було скасовано під час очікування. */
    public int cancelledCount() {
        return cancelledCount.get();
    }

    /** Скільки запитів ця репліка обробила до кінця (успішно або з помилкою). */
    public int completedCount() {
        return completedCount.get();
    }

    /**
     * Блокуючий виклик репліки.
     *
     * @throws InterruptedException якщо виклик скасовано під час очікування
     */
    public SensorPing fetch(SensorQuery query, MetricType metricType) throws InterruptedException {
        ThreadLocalRandom random = ThreadLocalRandom.current();
        long latencyMs = minLatencyMs == maxLatencyMs
                ? minLatencyMs
                : random.nextLong(minLatencyMs, maxLatencyMs + 1);
        try {
            Thread.sleep(latencyMs);
        } catch (InterruptedException e) {
            cancelledCount.incrementAndGet();
            throw e;
        }
        completedCount.incrementAndGet();
        if (random.nextDouble() < failureProbability) {
            throw new RuntimeException("Replica timeout");
        }
        double value = metricType.min() + random.nextDouble() * (metricType.max() - metricType.min());
        return new SensorPing(query.deviceId(), name, value, Instant.now());
    }
}
