import config.ServerConfig;
import replication.Replication;
import server.ConnectionThread;
import config.PersistenceConfig;
import storage.DataSignatures;
import utils.AOFReader;
import utils.RDBReader;

import java.io.IOException;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.file.Files;
import java.nio.file.Path;

public class Main {
    public static void main(String[] args) throws IOException {
        int port = 6379;

        for (int i = 0; i < args.length; i++) {
            switch (args[i]) {
                case "--port":
                    port = Integer.parseInt(args[++i]);
                    break;

                case "--replicaof":
                    ServerConfig.isReplica = true;
                    String[] master = args[++i].split("\\s+");
                    ServerConfig.masterHost = master[0];
                    ServerConfig.masterPort = Integer.parseInt(master[1]);
                    break;

                // RDB
                case "--dir":
                    PersistenceConfig.setDir(args[++i]);
                    break;

                case "--dbfilename":
                    PersistenceConfig.setDbfilename(args[++i]);
                    break;

                // AOF
                case "--appendonly":
                    PersistenceConfig.setAppendonly(args[++i]);
                    break;

                case "--appenddirname":
                    PersistenceConfig.setAppenddirname(args[++i]);
                    break;

                case "--appendfilename":
                    PersistenceConfig.setAppendfilename(args[++i]);
                    break;

                case "--appendfsync":
                    PersistenceConfig.setAppendfsync(args[++i]);
                    break;
            }
        }
        if (PersistenceConfig.getAppendonly().equalsIgnoreCase("yes")) {

            Path dir = Path.of(
                    PersistenceConfig.getDir(),
                    PersistenceConfig.getAppenddirname()
            );

            Files.createDirectories(dir);

            String filename = PersistenceConfig.getAppendfilename();

            Path manifest = dir.resolve(filename + ".manifest");

            if (!Files.exists(manifest)) {

                String aofFilename = filename + ".1.incr.aof";

                Files.createFile(dir.resolve(aofFilename));

                Files.writeString(
                        manifest,
                        "file " + aofFilename + " seq 1 type i\n"
                );
            }
            AOFReader.load();

        } else {

            String path = PersistenceConfig.getDir()
                    + "/" + PersistenceConfig.getDbfilename();

            RDBReader.load(path, DataSignatures.cache);
        }


        ServerSocket serverSocket = null;
        Socket clientSocket = null;

        try {
            serverSocket = new ServerSocket(port);
            serverSocket.setReuseAddress(true);

            if (ServerConfig.isReplica) {
                Socket masterSocket = Replication.connect(
                        ServerConfig.masterHost, ServerConfig.masterPort, port);

                new Thread(() -> Replication.listenForCommands(masterSocket)).start();
            }

            while (true) {
                clientSocket = serverSocket.accept();
                new Thread(new ConnectionThread(clientSocket)).start();
            }
        } catch (IOException e) {
            System.out.println("IOException: " + e.getMessage());
        } finally {
            try {
                if (clientSocket != null) clientSocket.close();
            } catch (IOException e) {
                System.out.println("IOException: " + e.getMessage());
            }
        }
    }
}