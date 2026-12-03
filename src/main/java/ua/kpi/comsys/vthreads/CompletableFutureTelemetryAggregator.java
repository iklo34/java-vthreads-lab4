package ua.kpi.comsys.vthreads;

import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

/**
 * Модель 2: асинхронні ланцюжки {@link CompletableFuture}.
 *
 * <p>Кожен виклик репліки перетворюється на {@code CompletableFuture}. Перша успішна
 * відповідь завершує спільний future {@code fastest}, а {@link CompletableFuture#allOf}
 * сигналізує, що всі репліки впали. Після цього решта викликів скасовується, і ланцюжок
 * {@code thenApply} формує звіт.
 *
 * <p>Чому не {@code supplyAsync}: {@link CompletableFuture#cancel(boolean)} <b>не перериває</b>
 * потік, який уже виконує задачу. Тому виклик подається через {@link ExecutorService#submit},
 * а скасування {@code CompletableFuture} передається у {@link Future#cancel(boolean)}, який
 * перериває блокуючий {@code Thread.sleep}. Виклики, як і в моделі 1, виконуються на пулі з
 * {@value ThreadPoolTelemetryAggregator#DEFAULT_POOL_SIZE} платформних потоків, тож моделі
 * відрізняються лише стилем програмування, а не ресурсами.
 */
public class CompletableFutureTelemetryAggregator extends AbstractTelemetryAggregator {

    private final ThreadPoolExecutor executor;

    public CompletableFutureTelemetryAggregator() {
        this(SimulatedReplica.defaultReplicas(), ThreadPoolTelemetryAggregator.DEFAULT_POOL_SIZE);
    }

    public CompletableFutureTelemetryAggregator(List<SimulatedReplica> replicas, int poolSize) {
        super(replicas);
        if (poolSize <= 0) {
            throw new IllegalArgumentException("poolSize must be greater than 0");
        }
        this.executor = new ThreadPoolExecutor(
                poolSize, poolSize,
                0L, TimeUnit.MILLISECONDS,
                new LinkedBlockingQueue<>(),
                ThreadPoolTelemetryAggregator.namedThreads("cf-pool-"));
    }

    /**
     * Неблокуюча версія: повертає future звіту одразу після запуску викликів.
     *
     * @throws IllegalArgumentException синхронно, якщо запит некоректний
     */
    public CompletableFuture<TelemetryReport> fetchFastestMetricAsync(SensorQuery query) {
        MetricType metricType = SensorQueryValidator.validate(query);
        long startNanos = System.nanoTime();
        return fastestOf(replicaCalls(query, metricType))
                .thenApply(ping -> buildReport(query, ping, startNanos));
    }

    @Override
    protected SensorPing awaitFastest(List<Callable<SensorPing>> replicaCalls) {
        try {
            return fastestOf(replicaCalls).join();
        } catch (CompletionException e) {
            if (e.getCause() instanceof TelemetryUnavailableException unavailable) {
                throw unavailable;
            }
            throw new TelemetryUnavailableException("Replica call failed", e.getCause());
        }
    }

    private CompletableFuture<SensorPing> fastestOf(List<Callable<SensorPing>> replicaCalls) {
        List<CompletableFuture<SensorPing>> calls = replicaCalls.stream()
                .map(this::callAsync)
                .toList();

        CompletableFuture<SensorPing> fastest = new CompletableFuture<>();
        calls.forEach(call -> call.thenAccept(fastest::complete));

        CompletableFuture.allOf(calls.toArray(CompletableFuture[]::new))
                .whenComplete((ignored, error) -> fastest.completeExceptionally(
                        new TelemetryUnavailableException("All replicas failed", unwrap(error))));

        fastest.whenComplete((ping, error) -> calls.forEach(call -> call.cancel(true)));
        return fastest;
    }

    /** Запускає виклик на пулі; скасування повернутого future перериває потік виклику. */
    private CompletableFuture<SensorPing> callAsync(Callable<SensorPing> call) {
        CompletableFuture<SensorPing> result = new CompletableFuture<>();
        Future<?> task = executor.submit(() -> {
            try {
                result.complete(call.call());
            } catch (InterruptedException e) {
                result.cancel(false);
            } catch (Exception e) {
                result.completeExceptionally(e);
            }
        });
        result.whenComplete((ping, error) -> {
            if (result.isCancelled()) {
                task.cancel(true);
            }
        });
        return result;
    }

    private static Throwable unwrap(Throwable error) {
        return error instanceof CompletionException && error.getCause() != null ? error.getCause() : error;
    }

    @Override
    public String modelName() {
        return "CompletableFuture(" + executor.getCorePoolSize() + ")";
    }

    @Override
    public void close() {
        executor.shutdownNow();
        try {
            if (!executor.awaitTermination(5, TimeUnit.SECONDS)) {
                System.err.println("CompletableFuture pool did not terminate in time");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
