import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Base64;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.Map;
import java.util.TreeMap;

record StoreSnapshot(String checksum, String payload) {
    static StoreSnapshot capture(Map<String, String> values) {
        byte[] data = encode(values);
        return new StoreSnapshot(digest(data), Base64.getEncoder().encodeToString(data));
    }

    static String checksum(Map<String, String> values) {
        return digest(encode(values));
    }

    static StoreSnapshot fromReply(String reply) throws IOException {
        if (reply == null) {
            throw new IOException("donor closed before sending its snapshot");
        }
        String[] fields = reply.split(" ", 3);
        if (fields.length != 3 || !fields[0].equals("SNAPSHOT")) {
            throw new IOException("unexpected snapshot reply");
        }
        return new StoreSnapshot(fields[1], fields[2]);
    }

    Map<String, String> restore() throws IOException {
        byte[] data = Base64.getDecoder().decode(payload);
        String text = StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(data)).toString();
        Map<String, String> values = new HashMap<>();
        if (!text.isEmpty()) {
            String[] lines = text.split("\n", -1);
            if (!lines[lines.length - 1].isEmpty()) {
                throw new IOException("incomplete snapshot entry");
            }
            for (int index = 0; index < lines.length - 1; index++) {
                String line = lines[index];
                int separator = line.indexOf(' ');
                if (separator <= 0 || values.putIfAbsent(line.substring(0, separator),
                        line.substring(separator + 1)) != null) {
                    throw new IOException("invalid snapshot entry");
                }
            }
        }
        if (!checksum.equals(checksum(values))) {
            throw new IOException("snapshot checksum mismatch");
        }
        return values;
    }

    String toReply() {
        return "SNAPSHOT " + checksum + " " + payload;
    }

    // Keys have no spaces and values have no newlines, so each entry has an unambiguous boundary.
    private static byte[] encode(Map<String, String> values) {
        StringBuilder text = new StringBuilder();
        new TreeMap<>(values).forEach((key, value) -> text.append(key).append(' ').append(value).append('\n'));
        return text.toString().getBytes(StandardCharsets.UTF_8);
    }

    private static String digest(byte[] data) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(data));
        } catch (NoSuchAlgorithmException missing) {
            throw new IllegalStateException("SHA-256 is unavailable", missing);
        }
    }
}
