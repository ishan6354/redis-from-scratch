package utils;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.Map;

public class RDBReader {

    public static void load(String path, Map<String, String> cache)
            throws IOException {

        File file = new File(path);

        if (!file.exists()) {
            return;
        }

        try (DataInputStream in = new DataInputStream(
                new BufferedInputStream(new FileInputStream(file)))) {

            byte[] header = new byte[9];
            in.readFully(header);

            Long expiry = null;

            while (true) {
                int opcode = in.readUnsignedByte();

                switch (opcode) {

                    // Auxiliary metadata
                    case 0xFA -> {
                        readString(in);
                        readString(in);
                    }

                    // Select database
                    case 0xFE -> readLength(in);

                    // Database size information
                    case 0xFB -> {
                        readLength(in);
                        readLength(in);
                    }

                    // Expiry in milliseconds
                    case 0xFC -> expiry = readLongLE(in);

                    // Expiry in seconds
                    case 0xFD -> expiry = readUnsignedIntLE(in) * 1000;

                    // End of RDB file
                    case 0xFF -> {
                        return;
                    }

                    // String key-value entry
                    case 0x00 -> {
                        String key = readString(in);
                        String value = readString(in);

                        if (expiry == null || expiry > System.currentTimeMillis()) {
                            cache.put(key, value);
                        }

                        expiry = null;
                    }
                }
            }
        }
    }

    private static String readString(DataInputStream in) throws IOException {
        Length length = readLength(in);

        if (length.encoding != -1) {
            return switch (length.encoding) {
                case 0 -> String.valueOf(in.readByte());
                case 1 -> String.valueOf(readShortLE(in));
                case 2 -> String.valueOf(readIntLE(in));
                default -> throw new IOException("Unsupported string encoding");
            };
        }

        byte[] bytes = new byte[length.value];
        in.readFully(bytes);

        return new String(bytes, StandardCharsets.UTF_8);
    }

    private static Length readLength(DataInputStream in) throws IOException {
        int first = in.readUnsignedByte();
        int type = (first & 0xC0) >> 6;

        if (type == 0) {
            return new Length(first & 0x3F, -1);
        }

        if (type == 1) {
            int second = in.readUnsignedByte();
            return new Length(((first & 0x3F) << 8) | second, -1);
        }

        if (type == 2) {
            if (first == 0x80) {
                return new Length(readIntBE(in), -1);
            }

            if (first == 0x81) {
                long length = in.readLong();
                if (length > Integer.MAX_VALUE) {
                    throw new IOException("RDB string too large");
                }
                return new Length((int) length, -1);
            }
        }

        return new Length(0, first & 0x3F);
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

        for (int i = 0; i < 8; i++) {
            result |= (long) in.readUnsignedByte() << (8 * i);
        }

        return result;
    }

    private record Length(int value, int encoding) {}
}