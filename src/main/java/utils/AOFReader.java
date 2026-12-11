package utils;

import config.PersistenceConfig;
import handler.CommandHandler;
import storage.DataSignatures;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class AOFReader {

    public static void load() throws IOException {

        if (!PersistenceConfig.getAppendonly().equalsIgnoreCase("yes")) {
            return;
        }

        Path dir = Path.of(
                PersistenceConfig.getDir(),
                PersistenceConfig.getAppenddirname()
        );

        Path manifest = dir.resolve(
                PersistenceConfig.getAppendfilename() + ".manifest"
        );


        List<String> lines = Files.readAllLines(manifest);

        Path baseFile = null;
        List<Path> incrementalFiles = new ArrayList<>();

        // Read manifest entries
        for (String line : lines) {

            String[] parts = line.split("\\s+");
            String filename = parts[1];
            String type = parts[5];

            if (type.equals("b")) {
                baseFile = dir.resolve(filename);
            } else if (type.equals("i")) {
                incrementalFiles.add(dir.resolve(filename));
            }
        }

        PersistenceConfig.setReplaying(true);

        try {

            // Load base RDB snapshot first, if present
            if (baseFile != null && Files.exists(baseFile)) {
                RDBReader.load(baseFile.toString(), DataSignatures.cache);
            }

            // Replay incremental AOF files
            for (Path file : incrementalFiles) {

                if (Files.exists(file)) {
                    replay(file);
                }
            }

        } finally {
            PersistenceConfig.setReplaying(false);
        }
    }

    private static void replay(Path file) throws IOException {

        boolean[] inTransaction = {false};
        List<List<String>> transactionQueue = new ArrayList<>();
        Map<String, Long> watchedKeys = new HashMap<>();

        try (InputStream input = Files.newInputStream(file)) {

            while (true) {

                List<String> args = RESPParser.parseCommand(input);

                if (args == null) {
                    break;
                }

                // Execute command without sending a response to a client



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
            throw new RuntimeException(e);
        } catch (NoSuchAlgorithmException e) {
            throw new RuntimeException(e);
        }
    }
}
