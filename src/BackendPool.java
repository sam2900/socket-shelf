import java.io.IOException;
import java.io.OutputStream;
import java.net.Socket;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

final class BackendPool implements AutoCloseable {
    private static final int MIN_WRITE_BACKENDS = 2;
    private static final int REQUEST_TIMEOUT_MS = 1_000;
    private static final int HEALTH_CHECK_INTERVAL_MS = 1_000;

    private final Backend[] backends;
    private final ExecutorService backendWorkers;
    // One thread can run the health check while the other enforces its socket deadline.
    private final ScheduledThreadPoolExecutor scheduler = new ScheduledThreadPoolExecutor(2);
    private int nextRead;

    BackendPool(int[] ports) {
        scheduler.setRemoveOnCancelPolicy(true);
        backends = new Backend[ports.length];
        backendWorkers = Executors.newFixedThreadPool(ports.length);
        for (int index = 0; index < ports.length; index++) {
            int port = ports[index];
            try {
                backends[index] = Backend.connect(port);
            } catch (IOException failure) {
                reportUnavailable(port, failure);
            }
        }
        checkHealth();
        scheduler.scheduleWithFixedDelay(this::checkHealth, HEALTH_CHECK_INTERVAL_MS,
                HEALTH_CHECK_INTERVAL_MS, TimeUnit.MILLISECONDS);
    }

    // A single order for proxy commands keeps concurrent writes consistent across live backends.
    synchronized String execute(KvProtocol.Command command) {
        return switch (command.operation()) {
            case SET, DEL -> writeToBackends(command);
            case GET, PING -> readFromBackend(command);
        };
    }

    private String writeToBackends(KvProtocol.Command command) {
        // Refresh health before sending a mutation, including between timer checks.
        if (broadcast(KvProtocol.PING).size() < MIN_WRITE_BACKENDS) {
            return KvProtocol.WRITE_UNAVAILABLE;
        }
        List<String> replies = broadcast(command);
        if (replies.size() < MIN_WRITE_BACKENDS) {
            return KvProtocol.WRITE_UNAVAILABLE;
        }
        return replies.contains(KvProtocol.OK) ? KvProtocol.OK : KvProtocol.NOT_FOUND;
    }

    private List<String> broadcast(KvProtocol.Command command) {
        List<CompletableFuture<String>> requests = new ArrayList<>(backends.length);
        for (int index = 0; index < backends.length; index++) {
            if (backends[index] != null) {
                int backendIndex = index;
                requests.add(CompletableFuture.supplyAsync(
                        () -> request(backendIndex, command), backendWorkers));
            }
        }
        return requests.stream().map(CompletableFuture::join).filter(Objects::nonNull).toList();
    }

    private String readFromBackend(KvProtocol.Command command) {
        for (int offset = 0; offset < backends.length; offset++) {
            int index = (nextRead + offset) % backends.length;
            String reply = request(index, command);
            if (reply != null) {
                if (command.operation() == KvProtocol.Operation.GET) {
                    nextRead = (index + 1) % backends.length;
                }
                return reply;
            }
        }
        return KvProtocol.READ_UNAVAILABLE;
    }

    private synchronized void checkHealth() {
        broadcast(KvProtocol.PING);
    }

    private String request(int index, KvProtocol.Command command) {
        Backend backend = backends[index];
        if (backend == null) {
            return null;
        }

        // Closing the socket releases a blocked read or write, even if the peer sends partial data.
        ScheduledFuture<?> deadline = scheduler.schedule(() -> TcpServer.closeQuietly(backend.socket()),
                REQUEST_TIMEOUT_MS, TimeUnit.MILLISECONDS);
        try {
            KvProtocol.writeLine(backend.output(), command.line());
            String reply = backend.reader().readLine();
            if (reply == null) {
                throw new IOException("backend closed the connection");
            }
            if (!validReply(command.operation(), reply)) {
                throw new IOException("unexpected reply to " + command.operation());
            }
            return reply;
        } catch (IOException failure) {
            backends[index] = null;
            TcpServer.closeQuietly(backend.socket());
            reportUnavailable(backend.port(), failure);
            return null;
        } finally {
            deadline.cancel(false);
        }
    }

    private static boolean validReply(KvProtocol.Operation operation, String reply) {
        return switch (operation) {
            case SET -> KvProtocol.OK.equals(reply);
            case DEL -> KvProtocol.OK.equals(reply) || KvProtocol.NOT_FOUND.equals(reply);
            case GET -> reply.startsWith(KvProtocol.VALUE_PREFIX) || KvProtocol.NOT_FOUND.equals(reply);
            case PING -> KvProtocol.PONG.equals(reply);
        };
    }

    private static void reportUnavailable(int port, IOException failure) {
        System.err.println("Backend " + port + " unavailable for this run: " + failure.getMessage());
    }

    @Override
    public synchronized void close() {
        backendWorkers.shutdownNow();
        scheduler.shutdownNow();
        for (Backend backend : backends) {
            if (backend != null) {
                TcpServer.closeQuietly(backend.socket());
            }
        }
        Arrays.fill(backends, null);
    }

    // Reusing one socket ties membership to the original process until it disconnects.
    private record Backend(int port, Socket socket, KvProtocol.LineReader reader, OutputStream output) {
        static Backend connect(int port) throws IOException {
            Socket socket = TcpServer.connect(port);
            try {
                return new Backend(port, socket, new KvProtocol.LineReader(socket.getInputStream()),
                        socket.getOutputStream());
            } catch (IOException failure) {
                TcpServer.closeQuietly(socket);
                throw failure;
            }
        }
    }
}
