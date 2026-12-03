package ua.kpi.comsys.vthreads;

import java.util.regex.Pattern;

/**
 * Перевірка вхідного запиту (крок 1). Спільна для всіх трьох реалізацій.
 */
final class SensorQueryValidator {

    private static final Pattern DEVICE_ID = Pattern.compile("DEV-[A-Z0-9]{4,8}");

    private SensorQueryValidator() {
    }

    /**
     * @return тип метрики із запиту
     * @throws IllegalArgumentException якщо запит або його поля некоректні
     */
    static MetricType validate(SensorQuery query) {
        if (query == null) {
            throw new IllegalArgumentException("query cannot be null");
        }
        if (query.deviceId() == null || !DEVICE_ID.matcher(query.deviceId()).matches()) {
            throw new IllegalArgumentException(
                    "deviceId must match DEV-[A-Z0-9]{4,8}, got: " + query.deviceId());
        }
        return MetricType.of(query.metricType())
                .orElseThrow(() -> new IllegalArgumentException(
                        "metricType must be one of TEMPERATURE, HUMIDITY, PRESSURE, VOLTAGE, got: "
                                + query.metricType()));
    }
}
