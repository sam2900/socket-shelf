import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.util.concurrent.TimeUnit;

final class TcpRelay {
    private static final int BUFFER_SIZE = 8_192;
    private static final int READ_POLL_MS = 250;
    private static final long REPLY_TIMEOUT_NANOS = TimeUnit.SECONDS.toNanos(1);

    private TcpRelay() {
    }

    static void serve(Socket client, int backendPort) throws IOException {
        OutputStream clientOutput = client.getOutputStream();
        Socket backend;
        try {
            backend = TcpServer.connect(backendPort);
        } catch (IOException unavailable) {
            KvProtocol.writeLine(clientOutput, KvProtocol.BACKEND_UNAVAILABLE);
            return;
        }

        try (backend) {
            backend.setSoTimeout(READ_POLL_MS);
            InputStream backendInput = backend.getInputStream();
            RelayState state = new RelayState();
            new Thread(() -> forwardClientBytes(client, backend, state)).start();
            forwardBackendBytes(backendInput, clientOutput, state);
        }
    }

    private static void forwardClientBytes(Socket client, Socket backend, RelayState state) {
        try {
            InputStream input = client.getInputStream();
            OutputStream output = backend.getOutputStream();
            byte[] buffer = new byte[BUFFER_SIZE];
            int length;
            while ((length = input.read(buffer)) != -1) {
                state.sentRequests(countLines(buffer, length));
                output.write(buffer, 0, length);
            }
            state.finishSending();
            backend.shutdownOutput();
        } catch (IOException failure) {
            TcpServer.closeQuietly(backend);
        }
    }

    private static void forwardBackendBytes(InputStream input, OutputStream output, RelayState state)
            throws IOException {
        byte[] buffer = new byte[BUFFER_SIZE];
        boolean atLineStart = true;
        while (!state.deadlineExpired()) {
            int length;
            try {
                length = input.read(buffer);
            } catch (SocketTimeoutException poll) {
                continue;
            } catch (IOException failure) {
                break;
            }
            if (length == -1) {
                break;
            }
            state.receivedReplies(countLines(buffer, length));
            output.write(buffer, 0, length);
            atLineStart = buffer[length - 1] == '\n';
        }

        if (!state.finishedCleanly()) {
            if (!atLineStart) {
                output.write('\n');
            }
            KvProtocol.writeLine(output, KvProtocol.BACKEND_UNAVAILABLE);
        }
    }

    private static int countLines(byte[] buffer, int length) {
        int lines = 0;
        for (int index = 0; index < length; index++) {
            if (buffer[index] == '\n') {
                lines++;
            }
        }
        return lines;
    }

    // Count complete commands and replies without changing the bytes we forward.
    private static final class RelayState {
        private long pendingReplies;
        private long deadline;
        private boolean clientFinished;

        synchronized void sentRequests(int lines) {
            if (lines > 0 && pendingReplies == 0) {
                resetDeadline();
            }
            pendingReplies += lines;
        }

        synchronized void receivedReplies(int lines) {
            if (lines > 0) {
                pendingReplies = Math.max(0, pendingReplies - lines);
                resetDeadline();
            }
        }

        synchronized void finishSending() {
            clientFinished = true;
            if (pendingReplies == 0) {
                resetDeadline();
            }
        }

        synchronized boolean deadlineExpired() {
            return (pendingReplies > 0 || clientFinished) && System.nanoTime() - deadline >= 0;
        }

        synchronized boolean finishedCleanly() {
            return clientFinished && pendingReplies == 0;
        }

        private void resetDeadline() {
            deadline = System.nanoTime() + REPLY_TIMEOUT_NANOS;
        }
    }
}
