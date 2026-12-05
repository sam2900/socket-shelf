import java.io.BufferedInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CharsetDecoder;
import java.nio.charset.StandardCharsets;
import java.util.function.Function;

final class KvProtocol {
    static final String OK = "OK";
    static final String VALUE_PREFIX = "VALUE ";
    static final String NOT_FOUND = "NOT_FOUND";
    static final String PONG = "PONG";
    static final String BAD_COMMAND = "ERR bad_command";
    static final String BACKEND_UNAVAILABLE = "ERR backend_unavailable";
    static final String READ_UNAVAILABLE = "ERR read_unavailable";
    static final String WRITE_UNAVAILABLE = "ERR write_unavailable";
    static final String NO_MAJORITY = "ERR no_majority";
    static final String SYNC_FAILED = "ERR sync_failed";
    static final Command PING = new Command(Operation.PING, null, null, "PING");
    static final Command INFO = new Command(Operation.INFO, null, null, "INFO");

    private KvProtocol() {
    }

    static void serve(Socket client, Function<Command, String> execute) throws IOException {
        LineReader reader = new LineReader(client.getInputStream());
        OutputStream output = client.getOutputStream();
        while (true) {
            String line;
            try {
                line = reader.readLine();
            } catch (CharacterCodingException invalidUtf8) {
                writeLine(output, BAD_COMMAND);
                continue;
            }
            if (line == null) {
                return;
            }
            Command command = parse(line);
            writeLine(output, command == null ? BAD_COMMAND : execute.apply(command));
        }
    }

    static Command parse(String line) {
        String commandLine = line.endsWith("\r") ? line.substring(0, line.length() - 1) : line;
        String[] fields = commandLine.split(" ", 3);
        Operation operation = switch (fields[0]) {
            case "SET" -> Operation.SET;
            case "GET" -> Operation.GET;
            case "DEL" -> Operation.DEL;
            case "PING" -> Operation.PING;
            case "INFO" -> Operation.INFO;
            case "DUMP" -> Operation.DUMP;
            case "SYNC" -> Operation.SYNC;
            case "CORRUPT" -> Operation.CORRUPT;
            default -> null;
        };
        if (operation == null || fields.length != operation.fieldCount
                || (fields.length > 1 && fields[1].isEmpty())) {
            return null;
        }
        String key = fields.length > 1 ? fields[1] : null;
        String value = fields.length > 2 ? fields[2] : null;
        return new Command(operation, key, value, line);
    }

    static void writeLine(OutputStream output, String line) throws IOException {
        output.write((line + "\n").getBytes(StandardCharsets.UTF_8));
        output.flush();
    }

    enum Operation {
        SET(3), GET(2), DEL(2), PING(1), INFO(1), DUMP(1), SYNC(2), CORRUPT(3);

        private final int fieldCount;

        Operation(int fieldCount) {
            this.fieldCount = fieldCount;
        }
    }

    record Command(Operation operation, String key, String value, String line) {
    }

    static final class LineReader {
        private final BufferedInputStream input;
        private final ByteArrayOutputStream frame = new ByteArrayOutputStream();
        private final CharsetDecoder decoder = StandardCharsets.UTF_8.newDecoder();

        LineReader(InputStream input) {
            this.input = new BufferedInputStream(input);
        }

        String readLine() throws IOException {
            frame.reset();
            int next;
            while ((next = input.read()) != -1) {
                if (next == '\n') {
                    return decoder.decode(ByteBuffer.wrap(frame.toByteArray())).toString();
                }
                frame.write(next);
            }
            return null;
        }
    }
}
