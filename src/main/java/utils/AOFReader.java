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

        Path dir = Path.of(baseDir, appendDir).toAbsolutePath().normalize();
        Path manifest = dir.resolve(filename + ".manifest");

        List<String> lines = Files.readAllLines(manifest, StandardCharsets.UTF_8);

        Path baseFile = null;
        List<Path> incrementalFiles = new ArrayList<>();

        for (String line : lines) {
            if (line.isBlank()) continue;

            String[] parts = line.trim().split("\\s+");
            Path file = dir.resolve(parts[1]);

            switch (parts[5]) {
                case "b" -> baseFile = file;
                case "i" -> incrementalFiles.add(file);
            }
        }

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
            throw new IOException(e);
        } catch (NoSuchAlgorithmException e) {
            throw new IOException(e);
        }
    }
}