package server;

import storage.ACLUser;
import storage.DataSignatures;
import utils.RESPParser;
import handler.CommandHandler;

import java.io.*;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.security.NoSuchAlgorithmException;
import java.util.*;

public class ConnectionThread implements Runnable {
    private final Socket clientSocket;
    private String authenticatedUser;

    public ConnectionThread(Socket clientSocket) {
        if (clientSocket == null) throw new IllegalArgumentException("Socket cannot be null");
        this.clientSocket = clientSocket;

        ACLUser defaultUser = DataSignatures.users.get("default");
        if (defaultUser != null && defaultUser.nopass)
            authenticatedUser = "default";
    }

    @Override
    public void run() {
        OutputStream outputStream = null;

        try (Socket socket = clientSocket) {
            InputStream inputStream = socket.getInputStream();
            outputStream = socket.getOutputStream();

            boolean[] inTransaction = {false};
            List<List<String>> transactionQueue = new ArrayList<>();
            Map<String, Long> watchedKeys = new HashMap<>();

            while (true) {
                List<String> args = RESPParser.parseCommand(inputStream);
                if (args == null) break;

                if (args.isEmpty()) {
                    outputStream.write("-ERR empty command\r\n".getBytes(StandardCharsets.UTF_8));
                    outputStream.flush();
                    continue;
                }

                if (!isAuthenticated() && !args.get(0).equalsIgnoreCase("AUTH")) {
                    outputStream.write(
                            "-NOAUTH Authentication required.\r\n".getBytes(StandardCharsets.UTF_8)
                    );
                    outputStream.flush();
                    continue;
                }

                CommandHandler.handle(
                        args, outputStream, inTransaction,
                        transactionQueue, watchedKeys, this
                );
            }

        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (IOException | NoSuchAlgorithmException e) {
            System.err.println("Client connection error: " + e.getMessage());
        } finally {
            cleanupSubscriptions(outputStream);
        }
    }

    private void cleanupSubscriptions(OutputStream outputStream) {
        if (outputStream == null) return;

        Set<String> channels = DataSignatures.clientSubscriptions.get(outputStream);

        if (channels != null) {
            for (String channel : new ArrayList<>(channels))
                DataSignatures.unsubscribe(outputStream, channel);
        }
    }

    public String getAuthenticatedUser() {
        return authenticatedUser;
    }

    public void setAuthenticatedUser(String username) {
        this.authenticatedUser = username;
    }

    public boolean isAuthenticated() {
        return authenticatedUser != null;
    }
}