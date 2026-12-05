import java.io.IOException;
import java.net.ServerSocket;
import java.util.concurrent.ConcurrentHashMap;

public final class KvServer {
    private static final int DEFAULT_PORT = 7101;

    private final ConcurrentHashMap<String, String> values = new ConcurrentHashMap<>();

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

        KvServer store = new KvServer();
        try (ServerSocket listener = TcpServer.listen(port)) {
            System.out.println("KV server listening on " + TcpServer.HOST + ":" + port);
            TcpServer.serve(listener, client -> KvProtocol.serve(client, store::execute));
        }
    }

    private String execute(KvProtocol.Command command) {
        return switch (command.operation()) {
            case SET -> {
                values.put(command.key(), command.value());
                yield KvProtocol.OK;
            }
            case GET -> {
                String value = values.get(command.key());
                yield value == null ? KvProtocol.NOT_FOUND : KvProtocol.VALUE_PREFIX + value;
            }
            case DEL -> values.remove(command.key()) == null ? KvProtocol.NOT_FOUND : KvProtocol.OK;
            case PING -> KvProtocol.PONG;
        };
    }
}
