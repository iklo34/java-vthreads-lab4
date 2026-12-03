package ua.kpi.comsys.vthreads;

/**
 * Запит на отримання метрики з IoT-пристрою.
 *
 * @param deviceId   ідентифікатор пристрою, шаблон {@code DEV-[A-Z0-9]{4,8}}
 * @param metricType тип метрики: TEMPERATURE, HUMIDITY, PRESSURE або VOLTAGE
 */
public record SensorQuery(String deviceId, String metricType) {}
