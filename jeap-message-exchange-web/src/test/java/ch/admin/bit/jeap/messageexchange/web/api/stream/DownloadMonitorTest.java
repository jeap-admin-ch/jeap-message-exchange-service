package ch.admin.bit.jeap.messageexchange.web.api.stream;

import ch.admin.bit.jeap.messageexchange.domain.MessageContent;
import io.micrometer.core.instrument.DistributionSummary;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;

import java.io.*;
import java.net.SocketException;
import java.util.Arrays;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@ExtendWith(OutputCaptureExtension.class)
class DownloadMonitorTest {

    private static final int BODY_SIZE = 50_000;

    private SimpleMeterRegistry meterRegistry;
    private DownloadMonitor downloadMonitor;
    private final UUID messageId = UUID.randomUUID();

    @BeforeEach
    void setUp() {
        meterRegistry = new SimpleMeterRegistry();
        downloadMonitor = new DownloadMonitor(meterRegistry);
    }

    @Test
    void completedDownload() throws IOException {
        MessageContent monitored = downloadMonitor.monitor(content(new ByteArrayInputStream(body())), DownloadMonitor.API_PARTNER_V4, messageId);
        ByteArrayOutputStream out = new ByteArrayOutputStream();

        try (InputStream in = monitored.inputStream()) {
            in.transferTo(out);
        }

        assertThat(out.toByteArray()).isEqualTo(body());
        assertThat(monitored.contentLength()).isEqualTo(BODY_SIZE);
        assertThat(timer("completed", "none").count()).isEqualTo(1);
        assertThat(bytes("completed").totalAmount()).isEqualTo(BODY_SIZE);
        assertThat(meterRegistry.find(DownloadMonitor.DOWNLOAD_TIMER).tag("outcome", "aborted").timer()).isNull();
    }

    @Test
    void objectStorageReadFailure_isRecordedAsAbortedWithCauseS3(CapturedOutput output) {
        InputStream failingStream = new FailingAfterInputStream(body(), 20_000, new SocketException("Connection reset"));
        MessageContent monitored = downloadMonitor.monitor(content(failingStream), DownloadMonitor.API_PARTNER_V4, messageId);

        assertThatThrownBy(() -> {
            try (InputStream in = monitored.inputStream()) {
                in.transferTo(OutputStream.nullOutputStream());
            }
        }).isInstanceOf(SocketException.class);

        assertThat(timer("aborted", "s3").count()).isEqualTo(1);
        assertThat(bytes("aborted").totalAmount()).isEqualTo(20_000);
        assertThat(output.getOut())
                .contains("Message download aborted: cause=s3, api=partner_v4, messageId=" + messageId + ", bytesRead=20000 of contentLength=50000")
                .contains("java.net.SocketException: Connection reset");
    }

    @Test
    void clientWriteFailure_isRecordedAsAbortedWithCauseClient() {
        MessageContent monitored = downloadMonitor.monitor(content(new ByteArrayInputStream(body())), DownloadMonitor.API_PARTNER_V3, messageId);
        OutputStream brokenClient = new OutputStream() {
            @Override
            public void write(int b) throws IOException {
                throw new IOException("Broken pipe");
            }

            @Override
            public void write(byte[] b, int off, int len) throws IOException {
                throw new IOException("Broken pipe");
            }
        };

        assertThatThrownBy(() -> {
            try (InputStream in = monitored.inputStream()) {
                in.transferTo(brokenClient);
            }
        }).hasMessage("Broken pipe");

        assertThat(timer("aborted", "client").count()).isEqualTo(1);
        assertThat(timer("aborted", "client").getId().getTag("api")).isEqualTo("partner_v3");
    }

    @Test
    void streamClosedBeforeFullyRead_isRecordedAsAbortedWithCauseClient(CapturedOutput output) throws IOException {
        MessageContent monitored = downloadMonitor.monitor(content(new ByteArrayInputStream(body())), DownloadMonitor.API_INTERNAL_V3, messageId);

        try (InputStream in = monitored.inputStream()) {
            in.readNBytes(1_000);
        }

        assertThat(timer("aborted", "client").count()).isEqualTo(1);
        assertThat(bytes("aborted").totalAmount()).isEqualTo(1_000);
        assertThat(output.getOut()).contains("body stream closed before the body was written to the end");
    }

    @Test
    void prematureEndOfObjectStorageStream_isRecordedAsAbortedWithCauseS3() throws IOException {
        byte[] truncatedBody = Arrays.copyOf(body(), 10_000);
        MessageContent monitored = downloadMonitor.monitor(content(new ByteArrayInputStream(truncatedBody)), DownloadMonitor.API_PARTNER_V4, messageId);

        try (InputStream in = monitored.inputStream()) {
            in.transferTo(OutputStream.nullOutputStream());
        }

        assertThat(timer("aborted", "s3").count()).isEqualTo(1);
    }

    @Test
    void closeTwice_recordsOnce() throws IOException {
        MessageContent monitored = downloadMonitor.monitor(content(new ByteArrayInputStream(body())), DownloadMonitor.API_PARTNER_V4, messageId);
        InputStream in = monitored.inputStream();
        in.transferTo(OutputStream.nullOutputStream());

        in.close();
        in.close();

        assertThat(timer("completed", "none").count()).isEqualTo(1);
    }

    private Timer timer(String outcome, String cause) {
        Timer timer = meterRegistry.find(DownloadMonitor.DOWNLOAD_TIMER).tag("outcome", outcome).tag("cause", cause).timer();
        assertThat(timer).isNotNull();
        return timer;
    }

    private DistributionSummary bytes(String outcome) {
        DistributionSummary summary = meterRegistry.find(DownloadMonitor.DOWNLOAD_BYTES).tag("outcome", outcome).summary();
        assertThat(summary).isNotNull();
        return summary;
    }

    private static MessageContent content(InputStream inputStream) {
        return new MessageContent(inputStream, BODY_SIZE);
    }

    private static byte[] body() {
        byte[] body = new byte[BODY_SIZE];
        Arrays.fill(body, (byte) 'x');
        return body;
    }

    /**
     * Delivers the first {@code failAfter} bytes of the body, then throws the given exception.
     */
    private static class FailingAfterInputStream extends InputStream {
        private final byte[] body;
        private final int failAfter;
        private final IOException failure;
        private int position;

        FailingAfterInputStream(byte[] body, int failAfter, IOException failure) {
            this.body = body;
            this.failAfter = failAfter;
            this.failure = failure;
        }

        @Override
        public int read() throws IOException {
            if (position >= failAfter) {
                throw failure;
            }
            return body[position++];
        }

        @Override
        public int read(byte[] b, int off, int len) throws IOException {
            if (position >= failAfter) {
                throw failure;
            }
            int n = Math.min(len, failAfter - position);
            System.arraycopy(body, position, b, off, n);
            position += n;
            return n;
        }
    }
}
