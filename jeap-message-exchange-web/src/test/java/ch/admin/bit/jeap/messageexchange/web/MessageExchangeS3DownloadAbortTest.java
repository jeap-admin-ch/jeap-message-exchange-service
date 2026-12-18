package ch.admin.bit.jeap.messageexchange.web;

import ch.admin.bit.jeap.messaging.kafka.test.KafkaIntegrationTestBase;
import ch.admin.bit.jeap.security.resource.semanticAuthentication.SemanticApplicationRole;
import ch.admin.bit.jeap.security.resource.token.JeapAuthenticationContext;
import ch.admin.bit.jeap.security.test.jws.JwsBuilder;
import ch.admin.bit.jeap.security.test.jws.JwsBuilderFactory;
import ch.admin.bit.jeap.security.test.resource.configuration.JeapOAuth2IntegrationTestResourceConfiguration;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.test.context.ContextConfiguration;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

import java.io.*;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketException;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import java.util.stream.IntStream;

import static ch.admin.bit.jeap.messageexchange.web.api.HeaderNames.HEADER_BP_ID;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Characterizes what happens when the S3 GetObject body breaks off after S3 has already sent its response
 * headers, i.e. after the MES has committed status 200 and Content-Length to the client (the body is streamed
 * from S3 to the client, see {@code ControllerStreams} / {@code S3ObjectStorageReadOnlyRepository}).
 * <p>
 * S3 is simulated by a minimal raw-socket HTTP server, as WireMock faults do not send the Content-Length header
 * the MES reads from the GetObject response. The client is a raw socket too, so that the received bytes and
 * whether the MES closes the connection can be observed. The tests also verify that the download metric and the
 * abort log of {@code DownloadMonitor} record the abort. Whether the client receives a truncated 200 or a clean 500
 * depends on whether Tomcat's response buffer (8 KB by default) had already been sent when S3 failed.
 */
@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.DEFINED_PORT,
        properties = {
                "server.port=8318",
                "jeap.messageexchange.kafka.topic.message-received=message-received",
                "jeap.messaging.kafka.error-topic-name=error",
                "jeap.messaging.kafka.system-name=test",
                "jeap.messaging.kafka.service-name=test",
                "spring.application.name=junit",
                "jeap.security.oauth2.resourceserver.authorization-server.issuer=" + JwsBuilder.DEFAULT_ISSUER,
                "jeap.security.oauth2.resourceserver.authorization-server.jwk-set-uri=http://localhost:${server.port}/.well-known/jwks.json",
                "jeap.messageexchange.objectstorage.connection.bucket-name-partner=test-bucket-partner",
                "jeap.messageexchange.objectstorage.connection.bucket-name-internal=test-bucket-internal",
                "jeap.messageexchange.objectstorage.connection.region=aws-global",
                "jeap.messageexchange.objectstorage.connection.access-key=test",
                "jeap.messageexchange.objectstorage.connection.secret-key=test",
                // short S3 socket timeout so that the stalled body times out quickly
                "jeap.messageexchange.objectstorage.connection.s3-timeout=1s",
                "jeap.messageexchange.housekeeping.enabled=false"
        })
@ContextConfiguration(classes = {MessageExchangeApplication.class, JeapOAuth2IntegrationTestResourceConfiguration.class})
@ExtendWith(OutputCaptureExtension.class)
class MessageExchangeS3DownloadAbortTest extends KafkaIntegrationTestBase {

    private static final int BODY_SIZE = 64 * 1024;
    private static final int BYTES_SENT_BEFORE_FAILURE = 16 * 1024;
    // less than Tomcat's response buffer (8 KB): the response is not committed yet when S3 fails
    private static final int BYTES_SENT_BEFORE_EARLY_FAILURE = 1024;
    private static final int CLIENT_READ_TIMEOUT_MILLIS = 10_000;

    private static final String BP_COMPLETE = "bp-complete";
    private static final String BP_RESET = "bp-reset";
    private static final String BP_STALL = "bp-stall";
    private static final String BP_RESET_EARLY = "bp-reset-early";

    private static final FakeS3 FAKE_S3 = new FakeS3();

    static PostgreSQLContainer postgres = new PostgreSQLContainer(DockerImageName.parse("postgres:17-alpine").asCompatibleSubstituteFor("postgres"));

    private static final SemanticApplicationRole B2B_MESSAGE_OUT_READ = SemanticApplicationRole.builder()
            .system("junit")
            .resource("b2bmessageout")
            .operation("read")
            .build();

    @LocalServerPort
    int serverPort;

    @Autowired
    private JwsBuilderFactory jwsBuilderFactory;

    @Autowired
    private MeterRegistry meterRegistry;

    @BeforeAll
    static void startContainers() {
        postgres.start();
    }

    @AfterAll
    static void stopContainers() {
        postgres.stop();
        FAKE_S3.close();
    }

    @DynamicPropertySource
    static void dynamicProperties(DynamicPropertyRegistry registry) {
        FAKE_S3.start();
        registry.add("jeap.messageexchange.objectstorage.connection.access-url", () -> "http://localhost:" + FAKE_S3.port());
        registry.add("spring.datasource.url", () -> postgres.getJdbcUrl());
        registry.add("spring.datasource.username", () -> postgres.getUsername());
        registry.add("spring.datasource.password", () -> postgres.getPassword());
    }

    @Test
    void getMessage_whenS3BodyIsComplete_thenClientReceivesFullBody() throws IOException {
        double completedBefore = downloadCount("completed", "none");

        DownloadResult result = download(BP_COMPLETE, UUID.randomUUID());

        assertThat(result.status()).isEqualTo(200);
        assertThat(result.contentLength()).isEqualTo(BODY_SIZE);
        assertThat(result.bodyBytes()).isEqualTo(BODY_SIZE);
        await().atMost(Duration.ofSeconds(5)).untilAsserted(() ->
                assertThat(downloadCount("completed", "none")).isEqualTo(completedBefore + 1));
    }

    @Test
    void getMessage_whenS3ConnectionIsResetMidBody(CapturedOutput output) throws IOException {
        double abortedBefore = downloadCount("aborted", "s3");
        long servletErrorsBefore = servletErrorCount(output, "java.net.SocketException: Connection reset");
        UUID messageId = UUID.randomUUID();

        DownloadResult result = download(BP_RESET, messageId);

        assertTruncatedResponseAndClosedConnection(result);
        assertFailureLoggedAsServletError(output, servletErrorsBefore, "java.net.SocketException: Connection reset");
        assertAbortRecorded(output, abortedBefore, messageId, BYTES_SENT_BEFORE_FAILURE, "java.net.SocketException: Connection reset");
    }

    @Test
    void getMessage_whenS3BodyStallsBeyondSocketTimeout(CapturedOutput output) throws IOException {
        double abortedBefore = downloadCount("aborted", "s3");
        long servletErrorsBefore = servletErrorCount(output, "java.net.SocketTimeoutException: Read timed out");
        UUID messageId = UUID.randomUUID();

        DownloadResult result = download(BP_STALL, messageId);

        assertTruncatedResponseAndClosedConnection(result);
        assertFailureLoggedAsServletError(output, servletErrorsBefore, "java.net.SocketTimeoutException: Read timed out");
        assertAbortRecorded(output, abortedBefore, messageId, BYTES_SENT_BEFORE_FAILURE, "java.net.SocketTimeoutException: Read timed out");
    }

    @Test
    void getMessage_whenS3ConnectionIsResetBeforeTheFirstResponseBufferIsSent(CapturedOutput output) throws IOException {
        double abortedBefore = downloadCount("aborted", "s3");
        UUID messageId = UUID.randomUUID();

        long servletErrorsBefore = servletErrorCount(output, "java.net.SocketException: Connection reset");

        DownloadResult result = download(BP_RESET_EARLY, messageId);

        // the response is not committed yet: the client receives a clean error response without message content
        assertThat(result.status()).isEqualTo(500);
        assertThat(new String(result.body(), StandardCharsets.UTF_8))
                .contains("<status>500</status>")
                .doesNotContain("xxxx");
        assertFailureLoggedAsServletError(output, servletErrorsBefore, "java.net.SocketException: Connection reset");
        assertAbortRecorded(output, abortedBefore, messageId, BYTES_SENT_BEFORE_EARLY_FAILURE, "java.net.SocketException: Connection reset");
    }

    /**
     * The download metric counts the abort with cause s3, and the abort is logged with the messageId - unlike the
     * Tomcat error, which carries no request context.
     */
    private void assertAbortRecorded(CapturedOutput output, double abortedBefore, UUID messageId, int expectedBytesRead, String expectedException) {
        await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> {
            assertThat(downloadCount("aborted", "s3")).isEqualTo(abortedBefore + 1);
            assertThat(output.getAll().lines()
                    .filter(line -> line.contains("Message download aborted: cause=s3, api=partner_v3, messageId=" + messageId)))
                    .singleElement()
                    .satisfies(line -> assertThat(line)
                            .contains("WARN")
                            .contains("bytesRead=" + expectedBytesRead + " of contentLength=" + BODY_SIZE)
                            .contains(expectedException));
        });
    }

    private double downloadCount(String outcome, String cause) {
        Timer timer = meterRegistry.find("jeap_mes_message_download")
                .tag("api", "partner_v3").tag("outcome", outcome).tag("cause", cause)
                .timer();
        return timer == null ? 0 : timer.count();
    }

    /**
     * Status and Content-Length are already sent when the S3 body breaks off after the first response buffer: the
     * client receives a 200 with fewer bytes than the Content-Length. The bytes received are the message content
     * read so far, followed by the Spring Boot error body (rendered after the response was committed, with status
     * 200). The MES then closes the connection - it does not leave it open.
     */
    private static void assertTruncatedResponseAndClosedConnection(DownloadResult result) {
        assertThat(result.status()).isEqualTo(200);
        assertThat(result.contentLength()).isEqualTo(BODY_SIZE);
        assertThat(result.bodyBytes()).isLessThan(BODY_SIZE);
        assertThat(result.nonMessageContent())
                .startsWith("<Map><timestamp>")
                .contains("<status>200</status>");
        assertThat(result.connectionOutcome()).isEqualTo(ConnectionOutcome.CLOSED_BY_SERVER);
    }

    /**
     * The failure is logged by Tomcat at ERROR level, outside the request's tracing context: the log line carries
     * neither traceId nor messageId, so a search by messageId does not find it. Tomcat may write the log line only
     * after the client has seen the connection close, hence the wait.
     */
    private static void assertFailureLoggedAsServletError(CapturedOutput output, long servletErrorsBefore, String expectedException) {
        await().atMost(Duration.ofSeconds(5)).untilAsserted(() ->
                assertThat(servletErrorCount(output, expectedException)).isEqualTo(servletErrorsBefore + 1));
    }

    /**
     * Counts the Tomcat ERROR log entries for an exception thrown by the dispatcher servlet whose stack trace starts
     * with the given exception. Only the line right after the log line counts, so the WARN line of the
     * {@code DownloadMonitor}, which names the same exception, is not mistaken for it.
     */
    private static long servletErrorCount(CapturedOutput output, String expectedException) {
        List<String> lines = output.getAll().lines().toList();
        return IntStream.range(0, lines.size() - 1)
                .filter(i -> lines.get(i).contains("Servlet.service() for servlet [dispatcherServlet]")
                        && lines.get(i).contains("ERROR")
                        && lines.get(i).contains("[junit,,]")
                        && lines.get(i + 1).contains(expectedException))
                .count();
    }

    private DownloadResult download(String bpId, UUID messageId) throws IOException {
        String token = jwsBuilderFactory.createValidForFixedLongPeriodBuilder(UUID.randomUUID().toString(), JeapAuthenticationContext.SYS)
                .withUserRoles(B2B_MESSAGE_OUT_READ)
                .build()
                .serialize();
        long start = System.nanoTime();
        try (Socket socket = new Socket("localhost", serverPort)) {
            socket.setSoTimeout(CLIENT_READ_TIMEOUT_MILLIS);
            OutputStream out = socket.getOutputStream();
            out.write(("GET /api/partner/v3/messages/" + messageId + " HTTP/1.1\r\n" +
                    "Host: localhost\r\n" +
                    "Accept: application/xml\r\n" +
                    "Authorization: Bearer " + token + "\r\n" +
                    HEADER_BP_ID + ": " + bpId + "\r\n" +
                    "\r\n").getBytes(StandardCharsets.US_ASCII));
            out.flush();

            InputStream in = new BufferedInputStream(socket.getInputStream());
            String statusLine = readLine(in);
            int status = Integer.parseInt(statusLine.split(" ")[1]);
            long contentLength = -1;
            String line;
            while (!(line = readLine(in)).isEmpty()) {
                if (line.toLowerCase().startsWith("content-length:")) {
                    contentLength = Long.parseLong(line.substring("content-length:".length()).trim());
                }
            }

            long bodyBytes = 0;
            ByteArrayOutputStream receivedBody = new ByteArrayOutputStream();
            ConnectionOutcome connectionOutcome;
            byte[] buffer = new byte[8192];
            try {
                int read;
                while ((read = in.read(buffer)) != -1) {
                    bodyBytes += read;
                    receivedBody.write(buffer, 0, read);
                    if (contentLength >= 0 && bodyBytes >= contentLength) {
                        break;
                    }
                }
                connectionOutcome = read == -1 ? ConnectionOutcome.CLOSED_BY_SERVER : ConnectionOutcome.BODY_COMPLETE;
            } catch (SocketTimeoutException e) {
                connectionOutcome = ConnectionOutcome.STILL_OPEN;
            } catch (SocketException e) {
                connectionOutcome = ConnectionOutcome.RESET_BY_SERVER;
            }
            long durationMillis = (System.nanoTime() - start) / 1_000_000;
            return new DownloadResult(status, contentLength, bodyBytes, connectionOutcome, durationMillis, receivedBody.toByteArray());
        }
    }

    private static String readLine(InputStream in) throws IOException {
        ByteArrayOutputStream line = new ByteArrayOutputStream();
        int b;
        while ((b = in.read()) != -1 && b != '\n') {
            if (b != '\r') {
                line.write(b);
            }
        }
        return line.toString(StandardCharsets.US_ASCII);
    }

    enum ConnectionOutcome {
        BODY_COMPLETE, CLOSED_BY_SERVER, RESET_BY_SERVER, STILL_OPEN
    }

    record DownloadResult(int status, long contentLength, long bodyBytes, ConnectionOutcome connectionOutcome, long durationMillis, byte[] body) {

        /**
         * The received body without the message content (the fake S3 sends only 'x').
         */
        String nonMessageContent() {
            return new String(body, StandardCharsets.UTF_8).replace("x", "");
        }
    }

    /**
     * Minimal S3 fake. HEAD on a bucket succeeds (startup check). GET on an object in the internal bucket answers
     * 200 with Content-Length {@link #BODY_SIZE}, then depending on the business partner id in the key: sends
     * the full body, sends part of it and resets the connection, or sends part of it and stalls.
     */
    static class FakeS3 implements Closeable {

        private ServerSocket serverSocket;

        void start() {
            try {
                serverSocket = new ServerSocket(0);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
            Thread acceptor = new Thread(this::acceptLoop, "fake-s3-acceptor");
            acceptor.setDaemon(true);
            acceptor.start();
        }

        int port() {
            return serverSocket.getLocalPort();
        }

        private void acceptLoop() {
            while (!serverSocket.isClosed()) {
                try {
                    Socket socket = serverSocket.accept();
                    Thread handler = new Thread(() -> handle(socket), "fake-s3-handler");
                    handler.setDaemon(true);
                    handler.start();
                } catch (IOException e) {
                    return;
                }
            }
        }

        private void handle(Socket socket) {
            try (socket) {
                InputStream in = new BufferedInputStream(socket.getInputStream());
                String requestLine = readLine(in);
                long requestContentLength = 0;
                String line;
                while (!(line = readLine(in)).isEmpty()) {
                    if (line.toLowerCase().startsWith("content-length:")) {
                        requestContentLength = Long.parseLong(line.substring("content-length:".length()).trim());
                    }
                }
                in.skipNBytes(requestContentLength);

                String[] parts = requestLine.split(" ");
                String method = parts[0];
                String path = parts[1];
                OutputStream out = socket.getOutputStream();

                if (!"GET".equals(method) || !path.startsWith("/test-bucket-internal/")) {
                    out.write("HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".getBytes(StandardCharsets.US_ASCII));
                    out.flush();
                    return;
                }

                byte[] body = new byte[BODY_SIZE];
                Arrays.fill(body, (byte) 'x');
                out.write(("HTTP/1.1 200 OK\r\n" +
                        "Content-Type: application/xml\r\n" +
                        "Content-Length: " + BODY_SIZE + "\r\n" +
                        "ETag: \"d41d8cd98f00b204e9800998ecf8427e\"\r\n" +
                        "Connection: close\r\n\r\n").getBytes(StandardCharsets.US_ASCII));

                if (path.contains("/" + BP_RESET_EARLY + "/")) {
                    out.write(body, 0, BYTES_SENT_BEFORE_EARLY_FAILURE);
                    out.flush();
                    socket.setSoLinger(true, 0);
                } else if (path.contains("/" + BP_RESET + "/")) {
                    out.write(body, 0, BYTES_SENT_BEFORE_FAILURE);
                    out.flush();
                    // RST instead of FIN
                    socket.setSoLinger(true, 0);
                } else if (path.contains("/" + BP_STALL + "/")) {
                    out.write(body, 0, BYTES_SENT_BEFORE_FAILURE);
                    out.flush();
                    Thread.sleep(5_000); // well beyond the configured S3 socket timeout of 1s
                } else {
                    out.write(body);
                    out.flush();
                }
            } catch (IOException e) {
                // the MES may close the connection early, irrelevant for the test
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }

        @Override
        public void close() {
            try {
                serverSocket.close();
            } catch (IOException e) {
                // ignore
            }
        }
    }
}
