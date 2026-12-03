package ua.kpi.comsys.vthreads;

import java.util.Arrays;
import java.util.Optional;

/**
 * Допустимі типи метрик і діапазони їхніх значень.
 */
public enum MetricType {
    TEMPERATURE(-40.0, 85.0),
    HUMIDITY(0.0, 100.0),
    PRESSURE(900.0, 1100.0),
    VOLTAGE(3.0, 24.0);

    private final double min;
    private final double max;

    MetricType(double min, double max) {
        this.min = min;
        this.max = max;
    }

    public double min() {
        return min;
    }

    public double max() {
        return max;
    }

    /** Повертає тип за точною назвою (з урахуванням регістру) або {@link Optional#empty()}. */
    public static Optional<MetricType> of(String name) {
        return Arrays.stream(values())
                .filter(type -> type.name().equals(name))
                .findFirst();
    }
}
