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
                case "--port" -> {
                    if (++i >= args.length) throw new IllegalArgumentException("Missing --port value");
                    port = Integer.parseInt(args[i]);
                    if (port < 1 || port > 65535) throw new IllegalArgumentException("Invalid port");
                }
                case "--replicaof" -> {
                    if (++i >= args.length) throw new IllegalArgumentException("Missing --replicaof value");
                    String[] master = args[i].trim().split("\\s+");
                    if (master.length != 2) throw new IllegalArgumentException("Invalid --replicaof format");

                    ServerConfig.isReplica = true;
                    ServerConfig.masterHost = master[0];
                    ServerConfig.masterPort = Integer.parseInt(master[1]);

                    if (ServerConfig.masterPort < 1 || ServerConfig.masterPort > 65535)
                        throw new IllegalArgumentException("Invalid master port");
                }
                case "--dir" -> {
                    if (++i >= args.length) throw new IllegalArgumentException("Missing --dir value");
                    PersistenceConfig.setDir(args[i]);
                }
                case "--dbfilename" -> {
                    if (++i >= args.length) throw new IllegalArgumentException("Missing --dbfilename value");
                    PersistenceConfig.setDbfilename(args[i]);
                }
                case "--appendonly" -> {
                    if (++i >= args.length) throw new IllegalArgumentException("Missing --appendonly value");
                    PersistenceConfig.setAppendonly(args[i]);
                }
                case "--appenddirname" -> {
                    if (++i >= args.length) throw new IllegalArgumentException("Missing --appenddirname value");
                    PersistenceConfig.setAppenddirname(args[i]);
                }
                case "--appendfilename" -> {
                    if (++i >= args.length) throw new IllegalArgumentException("Missing --appendfilename value");
                    PersistenceConfig.setAppendfilename(args[i]);
                }
                case "--appendfsync" -> {
                    if (++i >= args.length) throw new IllegalArgumentException("Missing --appendfsync value");
                    PersistenceConfig.setAppendfsync(args[i]);
                }
                default -> throw new IllegalArgumentException("Unknown argument: " + args[i]);
            }
        }

        if (PersistenceConfig.getAppendonly().equalsIgnoreCase("yes")) {
            Path dir = Path.of(PersistenceConfig.getDir(), PersistenceConfig.getAppenddirname());
            Files.createDirectories(dir);

            String filename = PersistenceConfig.getAppendfilename();
            Path manifest = dir.resolve(filename + ".manifest");

            if (!Files.exists(manifest)) {
                String aofFilename = filename + ".1.incr.aof";
                Path aofFile = dir.resolve(aofFilename);

                if (!Files.exists(aofFile)) Files.createFile(aofFile);

                Files.writeString(manifest, "file " + aofFilename + " seq 1 type i\n");
            }

            AOFReader.load();
        } else {
            Path path = Path.of(PersistenceConfig.getDir(), PersistenceConfig.getDbfilename());
            RDBReader.load(path.toString(), DataSignatures.cache);
        }

        try (ServerSocket serverSocket = new ServerSocket(port)) {
            serverSocket.setReuseAddress(true);

            if (ServerConfig.isReplica) {
                Socket masterSocket = Replication.connect(
                        ServerConfig.masterHost, ServerConfig.masterPort, port
                );
                new Thread(() -> Replication.listenForCommands(masterSocket)).start();
            }

            while (true) {
                Socket clientSocket = serverSocket.accept();
                new Thread(new ConnectionThread(clientSocket)).start();
            }
        } catch (IOException e) {
            System.out.println("IOException: " + e.getMessage());
        }
    }
}