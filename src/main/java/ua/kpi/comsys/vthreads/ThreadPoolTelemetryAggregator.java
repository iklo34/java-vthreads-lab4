package ua.kpi.comsys.vthreads;

import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Модель 1: класичні платформні потоки.
 *
 * <p>Виклики реплік виконуються у фіксованому пулі {@link ThreadPoolExecutor} на
 * {@value #DEFAULT_POOL_SIZE} потоків ОС. {@code invokeAny} повертає результат першої
 * успішної підзадачі та скасовує ({@code cancel(true)} → interrupt) решту.
 * Поки потік пулу «спить» у блокуючому I/O, він не може виконувати інші задачі,
 * тому пропускна здатність обмежена розміром пулу.
 */
public class ThreadPoolTelemetryAggregator extends AbstractTelemetryAggregator {

    public static final int DEFAULT_POOL_SIZE = 10;

    private final ThreadPoolExecutor pool;

    public ThreadPoolTelemetryAggregator() {
        this(SimulatedReplica.defaultReplicas(), DEFAULT_POOL_SIZE);
    }

    public ThreadPoolTelemetryAggregator(List<SimulatedReplica> replicas, int poolSize) {
        super(replicas);
        if (poolSize <= 0) {
            throw new IllegalArgumentException("poolSize must be greater than 0");
        }
        this.pool = new ThreadPoolExecutor(
                poolSize, poolSize,
                0L, TimeUnit.MILLISECONDS,
                new LinkedBlockingQueue<>(),
                namedThreads("replica-pool-"));
    }

    @Override
    protected SensorPing awaitFastest(List<Callable<SensorPing>> replicaCalls) {
        try {
            return pool.invokeAny(replicaCalls);
        } catch (ExecutionException e) {
            throw new TelemetryUnavailableException("All replicas failed", e.getCause());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new TelemetryUnavailableException("Interrupted while waiting for replicas", e);
        }
    }

    @Override
    public String modelName() {
        return "ThreadPoolExecutor(" + pool.getCorePoolSize() + ")";
    }

    @Override
    public void close() {
        pool.shutdownNow();
        try {
            if (!pool.awaitTermination(5, TimeUnit.SECONDS)) {
                System.err.println("Replica pool did not terminate in time");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    static ThreadFactory namedThreads(String prefix) {
        AtomicInteger counter = new AtomicInteger();
        return runnable -> {
            Thread thread = new Thread(runnable, prefix + counter.incrementAndGet());
            thread.setDaemon(true);
            return thread;
        };
    }
}
