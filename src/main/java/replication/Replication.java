package replication;

import storage.DataSignatures;
import utils.CountingInputStream;
import utils.RESPParser;
import utils.RDBReader;
import handler.CommandHandler;

import java.io.*;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;

public class Replication {

    private static volatile long initialReplicationOffset = 0;

    public static Socket connect(String host, int masterPort, int replicaPort) throws IOException {
        if (host == null || host.isBlank())
            throw new IOException("Invalid master host");

        if (masterPort < 1 || masterPort > 65535 ||
                replicaPort < 1 || replicaPort > 65535)
            throw new IOException("Invalid replication port");

        Socket socket = new Socket();

        try {
            socket.connect(new InetSocketAddress(host, masterPort), 10000);
            socket.setTcpNoDelay(true);

            InputStream input = socket.getInputStream();
            OutputStream output = socket.getOutputStream();

            sendCommand(output, "PING");
            expectResponse(input, "+PONG");

            sendCommand(output, "REPLCONF", "listening-port", String.valueOf(replicaPort));
            expectResponse(input, "+OK");

            sendCommand(output, "REPLCONF", "capa", "psync2");
            expectResponse(input, "+OK");

            sendCommand(output, "PSYNC", "?", "-1");

            String fullResync = readLine(input);
            if (fullResync == null)
                throw new EOFException("Master disconnected during PSYNC");

            String[] syncParts = fullResync.trim().split("\\s+");

            if (syncParts.length < 3 || !syncParts[0].equals("+FULLRESYNC"))
                throw new IOException("Unexpected PSYNC response: " + fullResync);

            long masterOffset;
            try {
                masterOffset = Long.parseLong(syncParts[2]);
            } catch (NumberFormatException e) {
                throw new IOException("Invalid FULLRESYNC offset", e);
            }

            if (masterOffset < 0)
                throw new IOException("Invalid FULLRESYNC offset");

            String bulkHeader = readLine(input);

            if (bulkHeader == null || !bulkHeader.startsWith("$"))
                throw new IOException("Invalid RDB bulk header");

            if (bulkHeader.startsWith("$EOF:"))
                throw new IOException("EOF-style RDB transfer is not supported");

            long length;
            try {
                length = Long.parseLong(bulkHeader.substring(1));
            } catch (NumberFormatException e) {
                throw new IOException("Invalid RDB length", e);
            }

            if (length < 0)
                throw new IOException("Invalid RDB length");

            receiveRDB(input, length);

            initialReplicationOffset = masterOffset;

            return socket;

        } catch (IOException | RuntimeException e) {
            try {
                socket.close();
            } catch (IOException closeError) {
                e.addSuppressed(closeError);
            }
            throw e;
        }
    }

    private static void receiveRDB(InputStream input, long length) throws IOException {
        if (length < 0)
            throw new IOException("Invalid RDB length");

        Path tempFile = Files.createTempFile("redis-replication-", ".rdb");

        try {
            try (OutputStream fileOutput = Files.newOutputStream(tempFile)) {
                byte[] buffer = new byte[8192];
                long remaining = length;

                while (remaining > 0) {
                    int bytesRead = input.read(
                            buffer, 0, (int) Math.min(buffer.length, remaining)
                    );

                    if (bytesRead == -1)
                        throw new EOFException("Incomplete RDB transfer");

                    if (bytesRead == 0) {
                        int b = input.read();
                        if (b == -1)
                            throw new EOFException("Incomplete RDB transfer");

                        fileOutput.write(b);
                        remaining--;
                    } else {
                        fileOutput.write(buffer, 0, bytesRead);
                        remaining -= bytesRead;
                    }
                }
            }

            // Do not read another byte here.
            // The next byte belongs to the next RESP replication command.

            Map<String, String> snapshot = new HashMap<>();

            RDBReader.load(tempFile.toString(), snapshot);

            DataSignatures.cache.clear();
            DataSignatures.cache.putAll(snapshot);

        } finally {
            Files.deleteIfExists(tempFile);
        }
    }

    private static void expectResponse(InputStream input, String expected) throws IOException {
        String response = readLine(input);

        if (response == null)
            throw new EOFException("Master disconnected during handshake");

        if (!response.equals(expected))
            throw new IOException("Unexpected master response: " + response);
    }

    private static void sendCommand(OutputStream output, String... args) throws IOException {
        if (args == null || args.length == 0)
            throw new IOException("Invalid replication command");

        StringBuilder command = new StringBuilder("*").append(args.length).append("\r\n");

        for (String arg : args) {
            if (arg == null) throw new IOException("Null replication argument");

            byte[] bytes = arg.getBytes(StandardCharsets.UTF_8);

            command.append("$").append(bytes.length).append("\r\n")
                    .append(arg).append("\r\n");
        }

        output.write(command.toString().getBytes(StandardCharsets.UTF_8));
        output.flush();
    }

    public static void listenForCommands(Socket socket) {
        if (socket == null) throw new IllegalArgumentException("Socket cannot be null");

        try (Socket masterSocket = socket) {
            CountingInputStream input = new CountingInputStream(masterSocket.getInputStream());
            OutputStream output = masterSocket.getOutputStream();

            long controlBytes = 0;

            while (true) {
                long before = input.getCount();

                List<String> command = RESPParser.parseCommand(input);

                if (command == null) break;
                if (command.isEmpty()) throw new IOException("Empty replication command");

                long after = input.getCount();

                if (command.size() >= 2 &&
                        command.get(0).equalsIgnoreCase("REPLCONF") &&
                        command.get(1).equalsIgnoreCase("GETACK")) {

                    controlBytes = Math.addExact(controlBytes, after - before);

                    long replicationOffset = Math.addExact(
                            initialReplicationOffset,
                            after - controlBytes
                    );

                    sendCommand(output, "REPLCONF", "ACK",
                            String.valueOf(replicationOffset));

                    continue;
                }

                CommandHandler.handle(
                        command,
                        OutputStream.nullOutputStream(),
                        new boolean[]{false},
                        new ArrayList<>(),
                        new HashMap<>(),
                        null
                );
            }

        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (Exception e) {
            System.err.println("Replication connection error: " + e.getMessage());
        }
    }

    private static String readLine(InputStream input) throws IOException {
        ByteArrayOutputStream response = new ByteArrayOutputStream();
        int b;

        while ((b = input.read()) != -1) {
            if (b == '\r') {
                if (input.read() != '\n')
                    throw new IOException("Invalid line terminator");

                return response.toString(StandardCharsets.UTF_8);
            }

            response.write(b);

            if (response.size() > 1_048_576)
                throw new IOException("Replication response line too large");
        }

        if (response.size() > 0)
            throw new EOFException("Incomplete replication response");

        return null;
    }
}