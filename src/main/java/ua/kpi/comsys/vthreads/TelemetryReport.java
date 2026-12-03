package ua.kpi.comsys.vthreads;

/**
 * Підсумковий звіт опитування реплік.
 *
 * @param traceId        ідентифікатор транзакції у форматі {@code "TRACE-IOT-" + UUID}
 * @param query          вхідний запит
 * @param fastestPing    відповідь найшвидшої репліки
 * @param totalLatencyMs повний час очікування в мілісекундах
 */
public record TelemetryReport(
        String traceId,
        SensorQuery query,
        SensorPing fastestPing,
        long totalLatencyMs
) {}
