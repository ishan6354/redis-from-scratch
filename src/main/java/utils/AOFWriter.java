package utils;

import config.PersistenceConfig;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.List;

public class AOFWriter {

    public static synchronized void append(List<String> args) throws IOException {
        if (!PersistenceConfig.getAppendonly().equalsIgnoreCase("yes") ||
                PersistenceConfig.isReplaying()) return;

        String baseDir = PersistenceConfig.getDir();
        String appendDir = PersistenceConfig.getAppenddirname();
        String filename = PersistenceConfig.getAppendfilename();

        Path dir = Path.of(baseDir, appendDir).toAbsolutePath().normalize();
        Path manifest = dir.resolve(filename + ".manifest");

        List<String> lines = Files.readAllLines(manifest, StandardCharsets.UTF_8);
        String aofFilename = null;

        for (String line : lines) {
            if (line.isBlank()) continue;

            String[] parts = line.trim().split("\\s+");
            if (parts[5].equals("i")) aofFilename = parts[1];
        }

        Path aofFile = dir.resolve(aofFilename).normalize();

        StringBuilder resp = new StringBuilder();
        resp.append("*").append(args.size()).append("\r\n");

        for (String arg : args) {
            int length = arg.getBytes(StandardCharsets.UTF_8).length;

            resp.append("$").append(length).append("\r\n")
                    .append(arg).append("\r\n");
        }

        byte[] data = resp.toString().getBytes(StandardCharsets.UTF_8);

        try (FileChannel channel = FileChannel.open(
                aofFile, StandardOpenOption.WRITE, StandardOpenOption.APPEND)) {

            ByteBuffer buffer = ByteBuffer.wrap(data);

            while (buffer.hasRemaining())
                channel.write(buffer);

            if ("always".equalsIgnoreCase(PersistenceConfig.getAppendfsync()))
                channel.force(true);
        }
    }
}