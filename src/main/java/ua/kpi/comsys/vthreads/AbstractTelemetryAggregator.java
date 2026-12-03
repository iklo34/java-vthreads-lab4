package ua.kpi.comsys.vthreads;

import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.TimeUnit;

/**
 * Спільний каркас трьох реалізацій.
 *
 * <p>Валідація (крок 1) і формування звіту (крок 5) однакові для всіх моделей. Підкласи
 * реалізують лише {@link #awaitFastest}: паралельне опитування реплік (крок 2), очікування
 * першої успішної відповіді (крок 3) і скасування решти підзадач (крок 4).
 */
public abstract class AbstractTelemetryAggregator implements NetworkTelemetryAggregator, AutoCloseable {

    static final String TRACE_PREFIX = "TRACE-IOT-";

    private final List<SimulatedReplica> replicas;

    protected AbstractTelemetryAggregator(List<SimulatedReplica> replicas) {
        if (replicas == null || replicas.isEmpty() || replicas.stream().anyMatch(Objects::isNull)) {
            throw new IllegalArgumentException("replicas must be a non-empty list without nulls");
        }
        this.replicas = List.copyOf(replicas);
    }

    @Override
    public final TelemetryReport fetchFastestMetric(SensorQuery query) {
        MetricType metricType = SensorQueryValidator.validate(query);
        long startNanos = System.nanoTime();
        SensorPing fastest = awaitFastest(replicaCalls(query, metricType));
        return buildReport(query, fastest, startNanos);
    }

    /**
     * Виконує виклики паралельно, повертає першу успішну відповідь і скасовує інші виклики.
     *
     * @throws TelemetryUnavailableException якщо жоден виклик не завершився успішно
     */
    protected abstract SensorPing awaitFastest(List<Callable<SensorPing>> replicaCalls);

    /** Назва моделі для звіту бенчмарку. */
    public abstract String modelName();

    protected final List<Callable<SensorPing>> replicaCalls(SensorQuery query, MetricType metricType) {
        return replicas.stream()
                .<Callable<SensorPing>>map(replica -> () -> replica.fetch(query, metricType))
                .toList();
    }

    protected static TelemetryReport buildReport(SensorQuery query, SensorPing fastest, long startNanos) {
        long latencyMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
        return new TelemetryReport(TRACE_PREFIX + UUID.randomUUID(), query, fastest, latencyMs);
    }

    @Override
    public void close() {
        // за замовчуванням ресурсів немає
    }
}
