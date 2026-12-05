import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;

final class TcpServer {
    static final String HOST = "127.0.0.1";
    static final int CONNECT_TIMEOUT_MS = 1_000;

    private TcpServer() {
    }

    static int parsePort(String argument) {
        int port = Integer.parseInt(argument);
        if (port < 1 || port > 65_535) {
            throw new IllegalArgumentException("Port must be between 1 and 65535: " + argument);
        }
        return port;
    }

    static ServerSocket listen(int port) throws IOException {
        return new ServerSocket(port, 0, InetAddress.getByName(HOST));
    }

    static Socket connect(int port) throws IOException {
        Socket socket = new Socket();
        try {
            socket.connect(new InetSocketAddress(HOST, port), CONNECT_TIMEOUT_MS);
            return socket;
        } catch (IOException failure) {
            closeQuietly(socket);
            throw failure;
        }
    }

    static void serve(ServerSocket listener, ConnectionHandler handler) throws IOException {
        while (true) {
            Socket client = listener.accept();
            new Thread(() -> {
                try (client) {
                    handler.handle(client);
                } catch (IOException failure) {
                    System.err.println("Connection " + client.getRemoteSocketAddress()
                            + " ended: " + failure.getMessage());
                }
            }).start();
        }
    }

    static void closeQuietly(Socket socket) {
        try {
            socket.close();
        } catch (IOException ignored) {
            // Another relay direction or timeout may already be closing the socket.
        }
    }

    @FunctionalInterface
    interface ConnectionHandler {
        void handle(Socket client) throws IOException;
    }
}
