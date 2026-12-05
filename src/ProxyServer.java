import java.io.IOException;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.Arrays;

public final class ProxyServer {
    public static void main(String[] args) throws IOException {
        int[] ports;
        try {
            if (args.length != 2 && args.length != 4) {
                throw new IllegalArgumentException("Expected a listen port and one or three backend ports.");
            }
            ports = Arrays.stream(args).mapToInt(TcpServer::parsePort).toArray();
            if (Arrays.stream(ports).distinct().count() != ports.length) {
                throw new IllegalArgumentException("Listen and backend ports must be distinct.");
            }
        } catch (IllegalArgumentException invalid) {
            System.err.println(invalid.getMessage());
            System.err.println("Usage: ProxyServer <port> <backend-port> [<backend-port> <backend-port>]");
            System.exit(2);
            return;
        }

        try (ServerSocket listener = TcpServer.listen(ports[0])) {
            if (ports.length == 2) {
                System.out.println("TCP proxy listening on " + TcpServer.HOST + ":" + ports[0]);
                TcpServer.serve(listener, client -> relay(client, ports[1]));
            } else {
                try (BackendPool backends = new BackendPool(Arrays.copyOfRange(ports, 1, ports.length))) {
                    System.out.println("Multi-store proxy listening on " + TcpServer.HOST + ":" + ports[0]);
                    TcpServer.serve(listener, client -> KvProtocol.serve(client, backends::execute));
                }
            }
        }
    }

    private static void relay(Socket client, int backendPort) throws IOException {
        try (Socket backend = TcpServer.connect(backendPort)) {
            new Thread(() -> forwardClientBytes(client, backend)).start();
            backend.getInputStream().transferTo(client.getOutputStream());
        }
    }

    private static void forwardClientBytes(Socket client, Socket backend) {
        try {
            client.getInputStream().transferTo(backend.getOutputStream());
            // The backend can still send replies after the client finishes sending.
            backend.shutdownOutput();
        } catch (IOException failure) {
            TcpServer.closeQuietly(backend);
        }
    }
}
