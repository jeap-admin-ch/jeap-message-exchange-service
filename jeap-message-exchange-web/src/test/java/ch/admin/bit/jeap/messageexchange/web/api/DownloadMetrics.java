package ch.admin.bit.jeap.messageexchange.web.api;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;

/**
 * Reads the download timer of {@code DownloadMonitor}, to verify that a controller endpoint monitors its download
 * with the right api tag.
 */
final class DownloadMetrics {

    private DownloadMetrics() {
    }

    static double completedDownloads(MeterRegistry meterRegistry, String api) {
        Timer timer = meterRegistry.find("jeap_mes_message_download")
                .tag("api", api)
                .tag("outcome", "completed")
                .tag("cause", "none")
                .timer();
        return timer == null ? 0 : timer.count();
    }
}
