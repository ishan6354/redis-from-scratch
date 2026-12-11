package utils;

import config.PersistenceConfig;
import handler.CommandHandler;
import storage.DataSignatures;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.security.NoSuchAlgorithmException;
import java.util.*;

public class AOFReader {

    public static void load() throws IOException {
        if (!PersistenceConfig.getAppendonly().equalsIgnoreCase("yes")) return;

        String baseDir = PersistenceConfig.getDir();
        String appendDir = PersistenceConfig.getAppenddirname();
        String filename = PersistenceConfig.getAppendfilename();

        if (baseDir == null || appendDir == null || filename == null ||
                baseDir.isBlank() || appendDir.isBlank() || filename.isBlank())
            throw new IOException("Invalid AOF configuration");

        Path dir = Path.of(baseDir, appendDir).toAbsolutePath().normalize();
        Path manifest = dir.resolve(filename + ".manifest").normalize();

        if (!manifest.startsWith(dir) || !Files.isRegularFile(manifest))
            throw new IOException("AOF manifest not found or invalid: " + manifest);

        List<String> lines = Files.readAllLines(manifest, StandardCharsets.UTF_8);
        Path baseFile = null;
        List<Path> incrementalFiles = new ArrayList<>();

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

            Path file = dir.resolve(parts[1]).normalize();

            if (!file.startsWith(dir) || !Files.isRegularFile(file))
                throw new IOException("AOF file missing or invalid: " + file);

            switch (parts[5]) {
                case "b" -> {
                    if (baseFile != null)
                        throw new IOException("Multiple base files in AOF manifest");
                    baseFile = file;
                }
                case "i" -> incrementalFiles.add(file);
                default -> throw new IOException("Unknown AOF file type: " + parts[5]);
            }
        }

        if (baseFile == null && incrementalFiles.isEmpty())
            throw new IOException("No AOF files found in manifest");

        boolean previousState = PersistenceConfig.isReplaying();
        PersistenceConfig.setReplaying(true);

        try {
            if (baseFile != null)
                RDBReader.load(baseFile.toString(), DataSignatures.cache);

            for (Path file : incrementalFiles)
                replay(file);

        } finally {
            PersistenceConfig.setReplaying(previousState);
        }
    }

    private static void replay(Path file) throws IOException {
        boolean[] inTransaction = {false};
        List<List<String>> transactionQueue = new ArrayList<>();
        Map<String, Long> watchedKeys = new HashMap<>();

        try (InputStream input = Files.newInputStream(file)) {
            while (true) {
                List<String> args = RESPParser.parseCommand(input);
                if (args == null) break;

                CommandHandler.handle(
                        args,
                        OutputStream.nullOutputStream(),
                        inTransaction,
                        transactionQueue,
                        watchedKeys,
                        null
                );
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("AOF replay interrupted", e);
        } catch (NoSuchAlgorithmException e) {
            throw new IOException("Error during AOF replay", e);
        }
    }
}