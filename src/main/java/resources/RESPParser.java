package resources;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

public class RESPParser {
    public static List<String> parseCommand(InputStream inputStream) throws IOException {
        String header = readLine(inputStream);
        if (header == null) {
            return null;
        }
        if (header.isEmpty()) {
            throw new IOException("Unexpected empty RESP header");
        }

        int numberOfArguments = Integer.parseInt(header.substring(1));
        List<String> args = new ArrayList<>();
        for (int i = 0; i < numberOfArguments; i++) {
            String bulkHeader = readLine(inputStream);
            int length = Integer.parseInt(bulkHeader.substring(1));
            byte[] data = inputStream.readNBytes(length);

            // Consume trailing CRLF
            inputStream.read();
            inputStream.read();
            args.add(new String(data, StandardCharsets.UTF_8));
        }
        return args;
    }

    private static String readLine(InputStream inputStream) throws IOException {

        ByteArrayOutputStream output = new ByteArrayOutputStream();

        int b;

        while ((b = inputStream.read()) != '\r') {
            if (b == -1) {
                return null;
            }
            output.write(b);
        }

        inputStream.read(); // Consume \n

        return output.toString(StandardCharsets.UTF_8);
    }
}
