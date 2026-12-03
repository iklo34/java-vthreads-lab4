package ua.kpi.comsys.vthreads;

import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * Модель 3: віртуальні потоки.
 *
 * <p>Для кожного запиту створюється {@link Executors#newVirtualThreadPerTaskExecutor()} у
 * try-with-resources: кожен виклик репліки отримує власний віртуальний потік. Блокуючий
 * {@code Thread.sleep} лише «паркує» віртуальний потік і звільняє потік-носій ОС, тож тисячі
 * одночасних запитів не вичерпують потоки операційної системи.
 *
 * <p>{@code invokeAny} повертає першу успішну відповідь і перериває інші підзадачі, а
 * {@code close()} наприкінці блоку чекає їхнього завершення. Після виходу з методу не
 * залишається жодного потоку, тобто витоків немає.
 */
public class VirtualThreadTelemetryAggregator extends AbstractTelemetryAggregator {

    public VirtualThreadTelemetryAggregator() {
        this(SimulatedReplica.defaultReplicas());
    }

    public VirtualThreadTelemetryAggregator(List<SimulatedReplica> replicas) {
        super(replicas);
    }

    @Override
    protected SensorPing awaitFastest(List<Callable<SensorPing>> replicaCalls) {
        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            return executor.invokeAny(replicaCalls);
        } catch (ExecutionException e) {
            throw new TelemetryUnavailableException("All replicas failed", e.getCause());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new TelemetryUnavailableException("Interrupted while waiting for replicas", e);
        }
    }

    @Override
    public String modelName() {
        return "Virtual Threads";
    }
}
