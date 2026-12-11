import config.ServerConfig;
import replication.Replication;
import server.ConnectionThread;
import config.PersistenceConfig;
import storage.DataSignatures;
import utils.AOFReader;
import utils.RDBReader;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

public class Main {

    public static void main(String[] args) throws IOException {
        int port = 6379;

        for (int i = 0; i < args.length; i++) {
            switch (args[i]) {
                case "--port" -> port = Integer.parseInt(args[++i]);

                case "--replicaof" -> {
                    String[] master = args[++i].trim().split("\\s+");
                    ServerConfig.isReplica = true;
                    ServerConfig.masterHost = master[0];
                    ServerConfig.masterPort = Integer.parseInt(master[1]);
                }

                case "--dir" -> PersistenceConfig.setDir(args[++i]);

                case "--dbfilename" -> PersistenceConfig.setDbfilename(args[++i]);

                case "--appendonly" -> PersistenceConfig.setAppendonly(args[++i]);

                case "--appenddirname" -> PersistenceConfig.setAppenddirname(args[++i]);

                case "--appendfilename" -> PersistenceConfig.setAppendfilename(args[++i]);

                case "--appendfsync" -> PersistenceConfig.setAppendfsync(args[++i]);
            }
        }

        String appendonly = PersistenceConfig.getAppendonly();

        if (appendonly.equalsIgnoreCase("yes")) {
            String base = PersistenceConfig.getDir();
            String appendDir = PersistenceConfig.getAppenddirname();
            String filename = PersistenceConfig.getAppendfilename();

            Path dir = Path.of(base).resolve(appendDir);
            Files.createDirectories(dir);

            Path manifest = dir.resolve(filename + ".manifest");
            Path aofFile = dir.resolve(filename + ".1.incr.aof");

            if (!Files.exists(manifest)) {
                if (!Files.exists(aofFile))
                    Files.createFile(aofFile);

                Files.writeString(
                        manifest,
                        "file " + aofFile.getFileName() + " seq 1 type i\n",
                        StandardOpenOption.CREATE_NEW,
                        StandardOpenOption.WRITE
                );
            }

            AOFReader.load();

        } else {
            String base = PersistenceConfig.getDir();
            String filename = PersistenceConfig.getDbfilename();

            Path path = Path.of(base).resolve(filename);

            RDBReader.load(path.toString(), DataSignatures.cache);
        }

        try (ServerSocket serverSocket = new ServerSocket()) {
            serverSocket.setReuseAddress(true);
            serverSocket.bind(new InetSocketAddress(port));

            if (ServerConfig.isReplica) {
                Socket masterSocket = Replication.connect(
                        ServerConfig.masterHost,
                        ServerConfig.masterPort,
                        port
                );

                new Thread(() -> Replication.listenForCommands(masterSocket)).start();
            }

            while (true) {
                Socket clientSocket = serverSocket.accept();
                new Thread(new ConnectionThread(clientSocket)).start();
            }
        }
    }
}