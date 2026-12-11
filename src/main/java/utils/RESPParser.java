package utils;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

public class RESPParser {
    public static List<String> parseCommand(InputStream inputStream) throws IOException {
        if (inputStream == null) throw new IllegalArgumentException("InputStream cannot be null");

        String header = readLine(inputStream);
        if (header == null) return null;
        if (!header.startsWith("*")) throw new IOException("Invalid RESP array header");

        int numberOfArguments;
        try {
            numberOfArguments = Integer.parseInt(header.substring(1));
        } catch (NumberFormatException e) {
            throw new IOException("Invalid argument count", e);
        }

        if (numberOfArguments < 0) throw new IOException("Invalid argument count");

        List<String> args = new ArrayList<>();

        for (int i = 0; i < numberOfArguments; i++) {
            String lengthHeader = readLine(inputStream);
            if (lengthHeader == null || !lengthHeader.startsWith("$"))
                throw new IOException("Invalid bulk string header");

            int length;
            try {
                length = Integer.parseInt(lengthHeader.substring(1));
            } catch (NumberFormatException e) {
                throw new IOException("Invalid bulk string length", e);
            }

            if (length < 0) throw new IOException("Invalid bulk string length");

            byte[] data = inputStream.readNBytes(length);
            if (data.length != length) throw new EOFException("Incomplete bulk string");

            if (inputStream.read() != '\r' || inputStream.read() != '\n')
                throw new IOException("Invalid bulk string terminator");

            args.add(new String(data, StandardCharsets.UTF_8));
        }

        return args;
    }

    private static String readLine(InputStream inputStream) throws IOException {
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        int b;

        while ((b = inputStream.read()) != '\r') {
            if (b == -1) {
                if (output.size() == 0) return null;
                throw new EOFException("Incomplete RESP line");
            }
            output.write(b);
        }

        if (inputStream.read() != '\n')
            throw new IOException("Invalid line terminator");

        return output.toString(StandardCharsets.UTF_8);
    }
}