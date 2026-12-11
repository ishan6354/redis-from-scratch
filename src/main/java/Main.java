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
                case "--port" -> {
                    if (++i >= args.length) throw new IllegalArgumentException("Missing --port value");
                    port = parsePort(args[i], "--port");
                }
                case "--replicaof" -> {
                    if (++i >= args.length) throw new IllegalArgumentException("Missing --replicaof value");
                    String[] master = args[i].trim().split("\\s+");
                    if (master.length != 2 || master[0].isBlank())
                        throw new IllegalArgumentException("Invalid --replicaof format");

                    ServerConfig.isReplica = true;
                    ServerConfig.masterHost = master[0];
                    ServerConfig.masterPort = parsePort(master[1], "master port");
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
                    if (!args[i].equalsIgnoreCase("yes") && !args[i].equalsIgnoreCase("no"))
                        throw new IllegalArgumentException("Invalid appendonly value");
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
                    if (!args[i].equalsIgnoreCase("always") &&
                            !args[i].equalsIgnoreCase("everysec") &&
                            !args[i].equalsIgnoreCase("no"))
                        throw new IllegalArgumentException("Invalid appendfsync value");
                    PersistenceConfig.setAppendfsync(args[i]);
                }
                default -> throw new IllegalArgumentException("Unknown argument: " + args[i]);
            }
        }

        String appendonly = PersistenceConfig.getAppendonly();
        if (appendonly == null) throw new IOException("Appendonly configuration is null");

        if (appendonly.equalsIgnoreCase("yes")) {
            String base = PersistenceConfig.getDir();
            String appendDir = PersistenceConfig.getAppenddirname();
            String filename = PersistenceConfig.getAppendfilename();

            if (base == null || base.isBlank() || appendDir == null ||
                    appendDir.isBlank() || filename == null || filename.isBlank())
                throw new IOException("Invalid AOF configuration");

            Path root = Path.of(base).toAbsolutePath().normalize();
            Path dir = root.resolve(appendDir).normalize();

            if (!dir.startsWith(root))
                throw new IOException("Append directory must be inside the configured directory");

            Path name = Path.of(filename);
            if (name.isAbsolute() || name.getNameCount() != 1 ||
                    filename.equals(".") || filename.equals(".."))
                throw new IOException("Invalid AOF filename");

            Files.createDirectories(dir);

            Path manifest = dir.resolve(filename + ".manifest");
            Path aofFile = dir.resolve(filename + ".1.incr.aof");

            if (!Files.exists(manifest)) {
                if (Files.exists(aofFile)) {
                    if (!Files.isRegularFile(aofFile) || Files.size(aofFile) > 0)
                        throw new IOException("Orphan or invalid AOF file without manifest");
                } else {
                    Files.createFile(aofFile);
                }

                Files.writeString(
                        manifest,
                        "file " + aofFile.getFileName() + " seq 1 type i\n",
                        StandardOpenOption.CREATE_NEW,
                        StandardOpenOption.WRITE
                );
            }

            AOFReader.load();

        } else if (appendonly.equalsIgnoreCase("no")) {
            String base = PersistenceConfig.getDir();
            String filename = PersistenceConfig.getDbfilename();

            if (base == null || base.isBlank() || filename == null || filename.isBlank())
                throw new IOException("Invalid RDB configuration");

            Path root = Path.of(base).toAbsolutePath().normalize();
            Path path = root.resolve(filename).normalize();

            if (!path.startsWith(root))
                throw new IOException("RDB file must be inside the configured directory");

            RDBReader.load(path.toString(), DataSignatures.cache);
        }

        try (ServerSocket serverSocket = new ServerSocket()) {
            serverSocket.setReuseAddress(true);
            serverSocket.bind(new InetSocketAddress(port));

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

    private static int parsePort(String value, String option) {
        int port;
        try {
            port = Integer.parseInt(value);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Invalid port for " + option, e);
        }

        if (port < 1 || port > 65535)
            throw new IllegalArgumentException("Port out of range for " + option);

        return port;
    }
}