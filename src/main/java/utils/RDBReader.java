package utils;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.Map;

public class RDBReader {

    public static void load(String path, Map<String, String> cache) throws IOException {
        if (path == null || path.isBlank()) throw new IOException("Invalid RDB path");
        if (cache == null) throw new IOException("Cache cannot be null");

        Path file = Path.of(path);
        if (Files.notExists(file)) return;
        if (!Files.isRegularFile(file)) throw new IOException("RDB path is not a file: " + path);

        try (DataInputStream in = new DataInputStream(
                new BufferedInputStream(Files.newInputStream(file)))) {

            byte[] header = new byte[9];
            in.readFully(header);

            String headerString = new String(header, StandardCharsets.US_ASCII);
            if (!headerString.startsWith("REDIS"))
                throw new IOException("Invalid RDB header");

            for (int i = 5; i < 9; i++) {
                if (header[i] < '0' || header[i] > '9')
                    throw new IOException("Invalid RDB version");
            }

            Long expiry = null;

            while (true) {
                int opcode = in.readUnsignedByte();

                switch (opcode) {
                    case 0xFA -> {
                        readString(in);
                        readString(in);
                    }
                    case 0xFE -> readPlainLength(in, "database index");
                    case 0xFB -> {
                        readPlainLength(in, "database size");
                        readPlainLength(in, "expiry table size");
                    }
                    case 0xFC -> {
                        expiry = readLongLE(in);
                        if (expiry < 0) throw new IOException("Invalid expiry timestamp");
                    }
                    case 0xFD -> expiry = readUnsignedIntLE(in) * 1000;
                    case 0xFF -> {
                        return;
                    }
                    case 0x00 -> {
                        String key = readString(in);
                        String value = readString(in);

                        if (expiry == null || expiry > System.currentTimeMillis())
                            cache.put(key, value);

                        expiry = null;
                    }
                    default -> throw new IOException(
                            "Unsupported RDB opcode: 0x" + Integer.toHexString(opcode)
                    );
                }
            }
        }
    }

    private static String readString(DataInputStream in) throws IOException {
        Length length = readLength(in);

        if (length.encoding() != -1) {
            return switch (length.encoding()) {
                case 0 -> String.valueOf(in.readByte());
                case 1 -> String.valueOf(readShortLE(in));
                case 2 -> String.valueOf(readIntLE(in));
                default -> throw new IOException("Unsupported string encoding: " + length.encoding());
            };
        }

        byte[] bytes = new byte[length.value()];
        in.readFully(bytes);
        return new String(bytes, StandardCharsets.UTF_8);
    }

    private static Length readLength(DataInputStream in) throws IOException {
        int first = in.readUnsignedByte();
        int type = (first & 0xC0) >> 6;

        if (type == 0) return new Length(first & 0x3F, -1);

        if (type == 1) {
            int second = in.readUnsignedByte();
            return new Length(((first & 0x3F) << 8) | second, -1);
        }

        if (type == 2) {
            if (first == 0x80) {
                int length = readIntBE(in);
                if (length < 0) throw new IOException("Invalid RDB string length");
                return new Length(length, -1);
            }

            if (first == 0x81) {
                long length = in.readLong();
                if (length < 0 || length > Integer.MAX_VALUE)
                    throw new IOException("RDB string too large");
                return new Length((int) length, -1);
            }

            throw new IOException("Unsupported RDB length encoding");
        }

        return new Length(0, first & 0x3F);
    }

    private static int readPlainLength(DataInputStream in, String field) throws IOException {
        Length length = readLength(in);
        if (length.encoding() != -1)
            throw new IOException("Invalid encoding for " + field);
        return length.value();
    }

    private static short readShortLE(DataInputStream in) throws IOException {
        int a = in.readUnsignedByte();
        int b = in.readUnsignedByte();
        return (short) (a | (b << 8));
    }

    private static int readIntLE(DataInputStream in) throws IOException {
        return in.readUnsignedByte()
                | (in.readUnsignedByte() << 8)
                | (in.readUnsignedByte() << 16)
                | (in.readUnsignedByte() << 24);
    }

    private static int readIntBE(DataInputStream in) throws IOException {
        return in.readInt();
    }

    private static long readUnsignedIntLE(DataInputStream in) throws IOException {
        return Integer.toUnsignedLong(readIntLE(in));
    }

    private static long readLongLE(DataInputStream in) throws IOException {
        long result = 0;
        for (int i = 0; i < 8; i++)
            result |= (long) in.readUnsignedByte() << (8 * i);
        return result;
    }

    private record Length(int value, int encoding) {}
}