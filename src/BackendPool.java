import java.io.IOException;
import java.io.OutputStream;
import java.net.Socket;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

final class BackendPool implements AutoCloseable {
    private static final int MIN_WRITE_BACKENDS = 2;
    private static final int MAJORITY = 2;
    private static final int REQUEST_TIMEOUT_MS = 1_000;
    private static final int RECOVERY_TIMEOUT_MS = 5_000;
    private static final int HEALTH_CHECK_INTERVAL_MS = 1_000;

    private final Backend[] backends;
    private final int[] ports;
    private final Mode mode;
    private final ExecutorService backendWorkers;
    // One thread can run the health check while the other enforces its socket deadline.
    private final ScheduledThreadPoolExecutor scheduler = new ScheduledThreadPoolExecutor(2);
    private int nextRead;

    BackendPool(int[] ports, Mode mode) {
        scheduler.setRemoveOnCancelPolicy(true);
        this.ports = ports;
        this.mode = mode;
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
            case GET -> mode == Mode.MAJORITY ? readWithMajority(command) : readFromBackend(command);
            case PING -> readFromBackend(command);
            case INFO, DUMP, SYNC, CORRUPT -> KvProtocol.BAD_COMMAND;
        };
    }

    private String writeToBackends(KvProtocol.Command command) {
        // Refresh health before sending a mutation, including between timer checks.
        if (broadcast(KvProtocol.PING).size() < MIN_WRITE_BACKENDS) {
            return KvProtocol.WRITE_UNAVAILABLE;
        }
        List<BackendReply> replies = broadcast(command);
        if (replies.size() < MIN_WRITE_BACKENDS) {
            return KvProtocol.WRITE_UNAVAILABLE;
        }
        return replies.stream().anyMatch(reply -> KvProtocol.OK.equals(reply.line()))
                ? KvProtocol.OK : KvProtocol.NOT_FOUND;
    }

    private List<BackendReply> broadcast(KvProtocol.Command command) {
        List<CompletableFuture<BackendReply>> requests = new ArrayList<>(backends.length);
        for (int index = 0; index < backends.length; index++) {
            if (backends[index] != null) {
                int backendIndex = index;
                requests.add(CompletableFuture.supplyAsync(
                        () -> new BackendReply(backendIndex, request(backendIndex, command)), backendWorkers));
            }
        }
        return requests.stream().map(CompletableFuture::join).filter(reply -> reply.line() != null).toList();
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
        if (mode != Mode.BASIC) {
            recoverMissingBackends();
        }
    }

    private String readWithMajority(KvProtocol.Command command) {
        List<BackendReply> replies = broadcast(command);
        if (replies.isEmpty()) {
            return KvProtocol.READ_UNAVAILABLE;
        }
        Map<String, Integer> votes = new HashMap<>();
        for (BackendReply reply : replies) {
            if (votes.merge(reply.line(), 1, Integer::sum) == MAJORITY) {
                repairDisagreement(command.key(), reply.line(), replies);
                return reply.line();
            }
        }
        System.err.println("No read majority for " + command.key());
        return KvProtocol.NO_MAJORITY;
    }

    private void repairDisagreement(String key, String winner, List<BackendReply> replies) {
        for (BackendReply reply : replies) {
            if (winner.equals(reply.line())) {
                continue;
            }
            String repair = KvProtocol.NOT_FOUND.equals(winner)
                    ? "DEL " + key
                    : "SET " + key + " " + winner.substring(KvProtocol.VALUE_PREFIX.length());
            // Use CRLF so a literal trailing carriage return in a value survives parsing.
            String result = request(reply.index(), KvProtocol.parse(repair + "\r"));
            System.err.println("Read repair for " + key + " on store " + ports[reply.index()]
                    + (result == null ? " failed" : " completed"));
        }
    }

    private void recoverMissingBackends() {
        if (Arrays.stream(backends).allMatch(Objects::isNull)) {
            return;
        }
        for (int index = 0; index < backends.length; index++) {
            if (backends[index] == null) {
                tryRecovery(index);
            }
        }
    }

    private void tryRecovery(int index) {
        Backend candidate;
        try {
            candidate = Backend.connect(ports[index]);
        } catch (IOException stillDown) {
            return;
        }
        try {
            StoreInfo donor = broadcast(KvProtocol.INFO).stream()
                    .map(reply -> StoreInfo.parse(ports[reply.index()], reply.line()))
                    .filter(Objects::nonNull)
                    .min(Comparator.comparingLong(StoreInfo::startedAt).thenComparingInt(StoreInfo::port))
                    .orElse(null);
            if (donor == null) {
                return;
            }

            KvProtocol.Command sync = KvProtocol.parse("SYNC " + donor.port());
            String reply = exchange(candidate, sync, RECOVERY_TIMEOUT_MS);
            if (KvProtocol.SYNC_FAILED.equals(reply)) {
                throw new IOException("store could not load the donor snapshot");
            }
            if (!reply.equals("SYNCED " + donor.checksum())) {
                throw new IOException("donor checksum changed during recovery");
            }
            StoreInfo restored = StoreInfo.parse(candidate.port(),
                    exchange(candidate, KvProtocol.INFO, REQUEST_TIMEOUT_MS));
            if (restored == null || !restored.checksum().equals(donor.checksum())) {
                throw new IOException("restored checksum does not match donor");
            }
            backends[index] = candidate;
            System.out.println("Store " + candidate.port() + " recovered from " + donor.port()
                    + " with checksum " + restored.checksum());
        } catch (IOException failure) {
            System.err.println("Recovery of store " + candidate.port() + " failed: " + failure.getMessage());
        } finally {
            if (backends[index] == null) {
                TcpServer.closeQuietly(candidate.socket());
            }
        }
    }

    private String request(int index, KvProtocol.Command command) {
        Backend backend = backends[index];
        if (backend == null) {
            return null;
        }

        try {
            return exchange(backend, command, REQUEST_TIMEOUT_MS);
        } catch (IOException failure) {
            backends[index] = null;
            TcpServer.closeQuietly(backend.socket());
            reportUnavailable(backend.port(), failure);
            return null;
        }
    }

    private String exchange(Backend backend, KvProtocol.Command command, int timeoutMs) throws IOException {
        // Closing the socket releases a blocked read or write, even if the peer sends partial data.
        ScheduledFuture<?> deadline = scheduler.schedule(() -> TcpServer.closeQuietly(backend.socket()),
                timeoutMs, TimeUnit.MILLISECONDS);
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
        } finally {
            deadline.cancel(false);
        }
    }

    private static boolean validReply(KvProtocol.Operation operation, String reply) {
        return switch (operation) {
            case SET, CORRUPT -> KvProtocol.OK.equals(reply);
            case DEL -> KvProtocol.OK.equals(reply) || KvProtocol.NOT_FOUND.equals(reply);
            case GET -> reply.startsWith(KvProtocol.VALUE_PREFIX) || KvProtocol.NOT_FOUND.equals(reply);
            case PING -> KvProtocol.PONG.equals(reply);
            case INFO -> reply.startsWith("INFO ");
            case DUMP -> reply.startsWith("SNAPSHOT ");
            case SYNC -> reply.startsWith("SYNCED ") || KvProtocol.SYNC_FAILED.equals(reply);
        };
    }

    private void reportUnavailable(int port, IOException failure) {
        System.err.println("Store " + port + " unavailable: " + failure.getMessage());
    }

    enum Mode {
        BASIC, RECOVER, MAJORITY
    }

    private record BackendReply(int index, String line) {
    }

    private record StoreInfo(int port, long startedAt, String checksum) {
        static StoreInfo parse(int port, String reply) {
            String[] fields = reply.split(" ", -1);
            if (fields.length != 5 || !fields[0].equals("INFO")) {
                return null;
            }
            try {
                return new StoreInfo(port, Long.parseLong(fields[1]), fields[4]);
            } catch (NumberFormatException invalid) {
                return null;
            }
        }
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
