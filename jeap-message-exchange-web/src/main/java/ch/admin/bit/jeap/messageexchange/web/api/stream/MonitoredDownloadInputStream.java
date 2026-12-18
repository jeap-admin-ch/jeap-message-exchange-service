package ch.admin.bit.jeap.messageexchange.web.api.stream;

import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.function.Consumer;

/**
 * Wraps the object storage stream of a message download and reports, once the stream is closed, whether the
 * download completed or was aborted, and on which side.
 * <p>
 * Spring writes an {@code InputStreamResource} body with {@link #transferTo(OutputStream)}, so a failure while
 * reading from the object storage and a failure while writing to the client can be told apart precisely.
 */
final class MonitoredDownloadInputStream extends FilterInputStream {

    private static final int TRANSFER_BUFFER_SIZE = 16384;

    private final long contentLength;
    private final Consumer<DownloadResult> onClose;
    private long bytesRead;
    private DownloadAbortCause abortCause;
    private Throwable failure;
    private boolean closed;

    MonitoredDownloadInputStream(InputStream objectStorageStream, long contentLength, Consumer<DownloadResult> onClose) {
        super(objectStorageStream);
        this.contentLength = contentLength;
        this.onClose = onClose;
    }

    @Override
    public int read() throws IOException {
        try {
            int b = super.read();
            if (b >= 0) {
                bytesRead++;
            } else {
                checkPrematureEnd();
            }
            return b;
        } catch (IOException | RuntimeException e) {
            markAborted(DownloadAbortCause.OBJECT_STORAGE, e);
            throw e;
        }
    }

    @Override
    public int read(byte[] b, int off, int len) throws IOException {
        try {
            int n = super.read(b, off, len);
            if (n > 0) {
                bytesRead += n;
            } else if (n < 0) {
                checkPrematureEnd();
            }
            return n;
        } catch (IOException | RuntimeException e) {
            markAborted(DownloadAbortCause.OBJECT_STORAGE, e);
            throw e;
        }
    }

    @Override
    public long transferTo(OutputStream out) throws IOException {
        byte[] buffer = new byte[TRANSFER_BUFFER_SIZE];
        long transferred = 0;
        int n;
        while ((n = read(buffer, 0, buffer.length)) >= 0) {
            try {
                out.write(buffer, 0, n);
            } catch (IOException | RuntimeException e) {
                markAborted(DownloadAbortCause.CLIENT, e);
                throw e;
            }
            transferred += n;
        }
        return transferred;
    }

    @Override
    public void close() throws IOException {
        if (closed) {
            return;
        }
        closed = true;
        try {
            super.close();
        } finally {
            if (abortCause == null && bytesRead < contentLength) {
                // closed before the body was fully read without a read error: the response was not written to the end
                abortCause = DownloadAbortCause.CLIENT;
            }
            onClose.accept(new DownloadResult(bytesRead, contentLength, abortCause, failure));
        }
    }

    private void checkPrematureEnd() {
        if (bytesRead < contentLength) {
            markAborted(DownloadAbortCause.OBJECT_STORAGE, null);
        }
    }

    private void markAborted(DownloadAbortCause cause, Throwable throwable) {
        if (abortCause == null) {
            abortCause = cause;
            failure = throwable;
        }
    }

    enum DownloadAbortCause {
        /**
         * Reading the body from the object storage failed (e.g. connection reset, socket timeout, premature end).
         */
        OBJECT_STORAGE("s3"),
        /**
         * Writing the body to the client failed, or the response was closed before the body was written to the end
         * (e.g. the client or a proxy closed the connection).
         */
        CLIENT("client");

        private final String tagValue;

        DownloadAbortCause(String tagValue) {
            this.tagValue = tagValue;
        }

        String tagValue() {
            return tagValue;
        }
    }

    /**
     * @param abortCause null if the download completed
     * @param failure    the exception that aborted the download, if any
     */
    record DownloadResult(long bytesRead, long contentLength, DownloadAbortCause abortCause, Throwable failure) {
        boolean aborted() {
            return abortCause != null;
        }
    }
}
