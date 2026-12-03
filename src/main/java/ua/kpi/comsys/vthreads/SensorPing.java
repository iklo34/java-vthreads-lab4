package ua.kpi.comsys.vthreads;

import java.time.Instant;

/**
 * Відповідь однієї репліки сервера даних.
 *
 * @param deviceId    ідентифікатор пристрою
 * @param replicaNode назва репліки, що відповіла
 * @param metricValue значення метрики
 * @param timestamp   момент формування відповіді
 */
public record SensorPing(
        String deviceId,
        String replicaNode,
        double metricValue,
        Instant timestamp
) {}
