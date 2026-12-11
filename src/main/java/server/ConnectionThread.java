package server;

import utils.RESPParser;
import handler.CommandHandler;
import java.io.*;
import java.net.Socket;
import java.security.NoSuchAlgorithmException;
import java.util.*;


public class ConnectionThread implements Runnable {
    Socket clientSocket;

    // Each client connection has its own authenticated user.
    private String authenticatedUser = "default";

    public ConnectionThread(Socket clientSocket) {
        this.clientSocket = clientSocket;
    }

    @Override
    public void run() {
        try {
            InputStream inputStream = clientSocket.getInputStream();
            OutputStream outputStream = clientSocket.getOutputStream();

            boolean[] inTransaction = {false};
            List<List<String>> transactionQueue = new ArrayList<>();
            Map<String, Long> watchedKeys = new HashMap<>();

            while (true) {
                List<String> args = RESPParser.parseCommand(inputStream);

                CommandHandler.handle(
                        args,
                        outputStream,
                        inTransaction,
                        transactionQueue,
                        watchedKeys,
                        this
                );
            }
        } catch (IOException | InterruptedException e) {
            throw new RuntimeException(e);
        } catch (NoSuchAlgorithmException e) {
            throw new RuntimeException(e);
        }
    }

    public String getAuthenticatedUser() {
        return authenticatedUser;
    }

    public void setAuthenticatedUser(String username) {
        this.authenticatedUser = username;
    }
}