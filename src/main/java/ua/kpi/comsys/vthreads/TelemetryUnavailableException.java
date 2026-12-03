package ua.kpi.comsys.vthreads;

/**
 * Жодна репліка не повернула відповідь (усі завершилися помилкою або очікування перервано).
 */
public class TelemetryUnavailableException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    public TelemetryUnavailableException(String message, Throwable cause) {
        super(message, cause);
    }
}
