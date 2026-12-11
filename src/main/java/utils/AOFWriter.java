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

        if (args == null || args.isEmpty())
            throw new IOException("Invalid AOF command");

        for (String arg : args)
            if (arg == null) throw new IOException("Null argument in AOF command");

        String baseDir = PersistenceConfig.getDir();
        String appendDir = PersistenceConfig.getAppenddirname();
        String filename = PersistenceConfig.getAppendfilename();

        if (baseDir == null || appendDir == null || filename == null ||
                baseDir.isBlank() || appendDir.isBlank() || filename.isBlank())
            throw new IOException("Invalid AOF configuration");

        Path dir = Path.of(baseDir, appendDir).toAbsolutePath().normalize();
        Path manifest = dir.resolve(filename + ".manifest");

        if (!Files.isRegularFile(manifest))
            throw new IOException("AOF manifest not found: " + manifest);

        List<String> lines = Files.readAllLines(manifest, StandardCharsets.UTF_8);
        String aofFilename = null;

        for (String line : lines) {
            if (line.isBlank()) continue;

            String[] parts = line.trim().split("\\s+");

            if (parts.length != 6 || !parts[0].equals("file") ||
                    !parts[2].equals("seq") || !parts[4].equals("type"))
                throw new IOException("Invalid AOF manifest entry: " + line);

            try {
                if (Long.parseLong(parts[3]) < 1)
                    throw new IOException("Invalid AOF sequence number");
            } catch (NumberFormatException e) {
                throw new IOException("Invalid AOF sequence number", e);
            }

            if (parts[5].equals("i")) aofFilename = parts[1];
        }

        if (aofFilename == null)
            throw new IOException("No incremental AOF file found in manifest");

        Path aofFile = dir.resolve(aofFilename).normalize();

        if (!aofFile.startsWith(dir))
            throw new IOException("Invalid AOF file path");

        if (!Files.isRegularFile(aofFile))
            throw new IOException("AOF file not found: " + aofFile);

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

            while (buffer.hasRemaining()) channel.write(buffer);

            if ("always".equalsIgnoreCase(PersistenceConfig.getAppendfsync()))
                channel.force(true);
        }
    }
}