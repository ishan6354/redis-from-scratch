import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

public class ReplicationManager {

    private static final List<OutputStream> replicas =
            new CopyOnWriteArrayList<>();

    public static void addReplica(OutputStream outputStream) {
        replicas.add(outputStream);
    }

    public static void propagateCommand(List<String> args) {

        // Encode command in RESP format
        StringBuilder command = new StringBuilder();

        command.append("*").append(args.size()).append("\r\n");

        for (String arg : args) {
            byte[] bytes = arg.getBytes(StandardCharsets.UTF_8);

            command.append("$")
                    .append(bytes.length)
                    .append("\r\n");

            command.append(arg).append("\r\n");
        }

        byte[] commandBytes =
                command.toString().getBytes(StandardCharsets.UTF_8);

        // Send to every connected replica
        for (OutputStream replica : replicas) {
            try {
                synchronized (replica) {
                    replica.write(commandBytes);
                    replica.flush();
                }
            } catch (IOException e) {
                replicas.remove(replica);
            }
        }
    }
}
