package ch.admin.bit.jeap.messageexchange.web.api.stream;

import ch.admin.bit.jeap.messageexchange.domain.MessageContent;
import ch.admin.bit.jeap.messageexchange.web.api.mdc.MessageIdBpIdMdcCloseable;
import ch.admin.bit.jeap.messageexchange.web.api.stream.MonitoredDownloadInputStream.DownloadResult;
import io.micrometer.core.instrument.DistributionSummary;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.UUID;

/**
 * Measures message downloads until the body has been handed to the network stack (not until the client has received
 * it - for small bodies, that is about the time to read the body from S3). The {@code @Timed} controller timers
 * stop when the controller returns the response body stream, before the body is transferred.
 * <ul>
 *     <li>{@value #DOWNLOAD_TIMER} (tags api, outcome=completed|aborted, cause=none|s3|client): duration from
 *     the controller handing out the body stream until the stream is closed</li>
 *     <li>{@value #DOWNLOAD_BYTES} (tags api, outcome): bytes read from the object storage</li>
 * </ul>
 * Aborted downloads are logged at WARN level with the messageId, as the error Tomcat logs for a failure while
 * writing the body carries no request context.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class DownloadMonitor {

    public static final String API_PARTNER_V3 = "partner_v3";
    public static final String API_PARTNER_V4 = "partner_v4";
    public static final String API_INTERNAL_V3 = "internal_v3";

    static final String DOWNLOAD_TIMER = "jeap_mes_message_download";
    static final String DOWNLOAD_BYTES = "jeap_mes_message_download_bytes";

    private static final String OUTCOME_COMPLETED = "completed";
    private static final String OUTCOME_ABORTED = "aborted";
    private static final String CAUSE_NONE = "none";
    private static final double[] PERCENTILES = {0.5, 0.8, 0.95, 0.99};

    private final MeterRegistry meterRegistry;

    public MessageContent monitor(MessageContent messageContent, String api, UUID messageId) {
        long startNanos = System.nanoTime();
        MonitoredDownloadInputStream monitoredStream = new MonitoredDownloadInputStream(
                messageContent.inputStream(), messageContent.contentLength(),
                result -> downloadFinished(api, messageId, Duration.ofNanos(System.nanoTime() - startNanos), result));
        return new MessageContent(monitoredStream, messageContent.contentLength(), messageContent.tags());
    }

    private void downloadFinished(String api, UUID messageId, Duration duration, DownloadResult result) {
        try {
            String outcome = result.aborted() ? OUTCOME_ABORTED : OUTCOME_COMPLETED;
            String cause = result.aborted() ? result.abortCause().tagValue() : CAUSE_NONE;
            Timer.builder(DOWNLOAD_TIMER)
                    .description("Time taken to hand a message body to the network stack, until the body stream is closed")
                    .tags("api", api, "outcome", outcome, "cause", cause)
                    .publishPercentiles(PERCENTILES)
                    .register(meterRegistry)
                    .record(duration);
            DistributionSummary.builder(DOWNLOAD_BYTES)
                    .description("Bytes of a message body read from the object storage for a download")
                    .baseUnit("bytes")
                    .tags("api", api, "outcome", outcome)
                    .publishPercentiles(PERCENTILES)
                    .register(meterRegistry)
                    .record(result.bytesRead());
            if (result.aborted()) {
                logAbortedDownload(api, messageId, duration, result, cause);
            }
        } catch (RuntimeException e) {
            log.warn("Failed to record the download metrics for messageId {}", messageId, e);
        }
    }

    private static void logAbortedDownload(String api, UUID messageId, Duration duration, DownloadResult result, String cause) {
        try (var _ = MessageIdBpIdMdcCloseable.mdcMessageId(messageId)) {
            log.warn("Message download aborted: cause={}, api={}, messageId={}, bytesRead={} of contentLength={}, durationMs={}, error={}",
                    cause, api, messageId, result.bytesRead(), result.contentLength(), duration.toMillis(),
                    describeFailure(result));
        }
    }

    private static String describeFailure(DownloadResult result) {
        if (result.failure() != null) {
            return result.failure().toString();
        }
        return result.abortCause() == MonitoredDownloadInputStream.DownloadAbortCause.OBJECT_STORAGE
                ? "premature end of the object storage stream"
                : "body stream closed before the body was written to the end";
    }
}
