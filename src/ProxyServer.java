import java.io.IOException;
import java.net.ServerSocket;
import java.util.Arrays;

public final class ProxyServer {
    public static void main(String[] args) throws IOException {
        BackendPool.Mode mode = args.length == 0 ? BackendPool.Mode.BASIC : switch (args[0]) {
            case "--recover" -> BackendPool.Mode.RECOVER;
            case "--majority" -> BackendPool.Mode.MAJORITY;
            default -> BackendPool.Mode.BASIC;
        };
        int[] ports;
        try {
            int firstPort = mode == BackendPool.Mode.BASIC ? 0 : 1;
            ports = Arrays.stream(args, firstPort, args.length).mapToInt(TcpServer::parsePort).toArray();
            if (ports.length != 4 && (ports.length != 2 || mode != BackendPool.Mode.BASIC)) {
                throw new IllegalArgumentException("Expected a listen port and one or three backend ports.");
            }
            if (Arrays.stream(ports).distinct().count() != ports.length) {
                throw new IllegalArgumentException("Listen and backend ports must be distinct.");
            }
        } catch (IllegalArgumentException invalid) {
            System.err.println(invalid.getMessage());
            System.err.println("Usage: ProxyServer [--recover|--majority] <port> <backend-port>"
                    + " [<backend-port> <backend-port>]");
            System.exit(2);
            return;
        }

        try (ServerSocket listener = TcpServer.listen(ports[0])) {
            if (ports.length == 2) {
                System.out.println("TCP proxy listening on " + TcpServer.HOST + ":" + ports[0]);
                TcpServer.serve(listener, client -> TcpRelay.serve(client, ports[1]));
            } else {
                try (BackendPool backends = new BackendPool(Arrays.copyOfRange(ports, 1, ports.length), mode)) {
                    System.out.println("Multi-store proxy listening on " + TcpServer.HOST + ":" + ports[0]);
                    TcpServer.serve(listener, client -> KvProtocol.serve(client, backends::execute));
                }
            }
        }
    }
}
