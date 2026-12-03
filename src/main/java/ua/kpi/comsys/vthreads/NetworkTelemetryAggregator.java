package ua.kpi.comsys.vthreads;

/**
 * Сервіс, що паралельно опитує репліки сервера даних і повертає найшвидшу відповідь.
 */
public interface NetworkTelemetryAggregator {

    TelemetryReport fetchFastestMetric(SensorQuery query);
}
