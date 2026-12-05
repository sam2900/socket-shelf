import java.io.IOException;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;

public final class KvServer {
    private static final int DEFAULT_PORT = 7101;
    private static final int SNAPSHOT_READ_TIMEOUT_MS = 3_000;

    private final int port;
    private final long startedAt = System.currentTimeMillis();
    private final long startedNanos = System.nanoTime();
    private Map<String, String> values = new HashMap<>();
    private boolean recovering;

    private KvServer(int port) {
        this.port = port;
    }

    public static void main(String[] args) throws IOException {
        int port;
        try {
            if (args.length > 1) {
                throw new IllegalArgumentException("Expected at most one port.");
            }
            port = args.length == 0 ? DEFAULT_PORT : TcpServer.parsePort(args[0]);
        } catch (IllegalArgumentException invalid) {
            System.err.println(invalid.getMessage());
            System.err.println("Usage: KvServer [port]");
            System.exit(2);
            return;
        }

        KvServer store = new KvServer(port);
        try (ServerSocket listener = TcpServer.listen(port)) {
            System.out.println("KV server listening on " + TcpServer.HOST + ":" + port);
            TcpServer.serve(listener, client -> KvProtocol.serve(client, store::execute));
        }
    }

    private String execute(KvProtocol.Command command) {
        if (command.operation() == KvProtocol.Operation.SYNC) {
            return syncFrom(command.key());
        }
        return executeLocally(command);
    }

    private synchronized String executeLocally(KvProtocol.Command command) {
        if (recovering) {
            switch (command.operation()) {
                case GET, DUMP -> { return KvProtocol.READ_UNAVAILABLE; }
                case SET, DEL, CORRUPT -> { return KvProtocol.WRITE_UNAVAILABLE; }
                default -> { }
            }
        }
        return switch (command.operation()) {
            case SET, CORRUPT -> {
                values.put(command.key(), command.value());
                yield KvProtocol.OK;
            }
            case GET -> {
                String value = values.get(command.key());
                yield value == null ? KvProtocol.NOT_FOUND : KvProtocol.VALUE_PREFIX + value;
            }
            case DEL -> values.remove(command.key()) == null ? KvProtocol.NOT_FOUND : KvProtocol.OK;
            case PING -> KvProtocol.PONG;
            case INFO -> {
                long uptime = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startedNanos);
                yield "INFO " + startedAt + " " + uptime + " " + values.size() + " "
                        + StoreSnapshot.checksum(values);
            }
            case DUMP -> StoreSnapshot.capture(values).toReply();
            case SYNC -> throw new IllegalStateException("Sync must run outside the store lock");
        };
    }

    private String syncFrom(String donorArgument) {
        int donorPort;
        try {
            donorPort = TcpServer.parsePort(donorArgument);
        } catch (IllegalArgumentException invalid) {
            return KvProtocol.BAD_COMMAND;
        }
        synchronized (this) {
            if (recovering || donorPort == port) {
                return KvProtocol.SYNC_FAILED;
            }
            recovering = true;
        }

        try (Socket donor = TcpServer.connect(donorPort)) {
            donor.setSoTimeout(SNAPSHOT_READ_TIMEOUT_MS);
            KvProtocol.writeLine(donor.getOutputStream(), "DUMP");
            StoreSnapshot snapshot = StoreSnapshot.fromReply(
                    new KvProtocol.LineReader(donor.getInputStream()).readLine());
            Map<String, String> restored = snapshot.restore();
            synchronized (this) {
                values = restored;
                return "SYNCED " + snapshot.checksum();
            }
        } catch (IOException | IllegalArgumentException failure) {
            System.err.println("Snapshot from store " + donorPort + " failed: " + failure.getMessage());
            return KvProtocol.SYNC_FAILED;
        } finally {
            synchronized (this) {
                recovering = false;
            }
        }
    }
}
