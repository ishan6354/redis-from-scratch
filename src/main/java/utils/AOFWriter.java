package utils;
import config.PersistenceConfig;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.List;

public class AOFWriter {

    public static void append(List<String> args) throws IOException {

        if (!PersistenceConfig.getAppendonly().equalsIgnoreCase("yes")||PersistenceConfig.isReplaying())
            return;

        Path dir = Path.of(
                PersistenceConfig.getDir(),
                PersistenceConfig.getAppenddirname()
        );

        // Read manifest
        Path manifest = dir.resolve(
                PersistenceConfig.getAppendfilename() + ".manifest"
        );

        List<String> lines = Files.readAllLines(manifest);

        String aofFilename = null;

        // Find active incremental file
        for (String line : lines) {
            String[] parts = line.split("\\s+");

            if(parts[5].equals("i")) aofFilename = parts[1];

        }

        Path aofFile = dir.resolve(aofFilename);

        // Convert command into RESP
        StringBuilder resp = new StringBuilder();
        resp.append("*").append(args.size()).append("\r\n");

        for (String arg : args) {
            int length = arg.getBytes(StandardCharsets.UTF_8).length;

            resp.append("$").append(length).append("\r\n")
                    .append(arg).append("\r\n");
        }

        byte[] data = resp.toString().getBytes(StandardCharsets.UTF_8);

        // Append command to AOF
        try (FileChannel channel = FileChannel.open(
                aofFile,
                StandardOpenOption.CREATE,
                StandardOpenOption.WRITE,
                StandardOpenOption.APPEND
        )) {
            ByteBuffer buffer = ByteBuffer.wrap(data);

            while (buffer.hasRemaining()) {
                channel.write(buffer);
            }

            // Force synchronization when appendfsync = always
            if (PersistenceConfig.getAppendfsync().equalsIgnoreCase("always")) {
                channel.force(true);
            }
        }
    }
}
