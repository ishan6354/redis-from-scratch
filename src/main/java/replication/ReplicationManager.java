package replication;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;

public class ReplicationManager {

    private static final List<OutputStream> replicas = new CopyOnWriteArrayList<>();
    private static final Map<OutputStream, Long> replicaOffsets = new ConcurrentHashMap<>();
    private static long masterOffset = 0;

    public static void addReplica(OutputStream outputStream) {
        replicas.add(outputStream);
        replicaOffsets.put(outputStream, 0L);
    }

    public static void propagateCommand(List<String> args) {
        propagateCommand(args, true);
    }

    public static void propagateCommand(List<String> args, boolean updateOffset) {
        StringBuilder command = new StringBuilder("*").append(args.size()).append("\r\n");

        for (String arg : args) {
            byte[] bytes = arg.getBytes(StandardCharsets.UTF_8);
            command.append("$").append(bytes.length).append("\r\n")
                    .append(arg).append("\r\n");
        }

        byte[] commandBytes = command.toString().getBytes(StandardCharsets.UTF_8);

        if (updateOffset) {
            synchronized (ReplicationManager.class) {
                masterOffset += commandBytes.length;
            }
        }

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

    public static synchronized void acknowledge(OutputStream replica, long offset) {
        replicaOffsets.put(replica, offset);
        ReplicationManager.class.notifyAll();
    }

    public static synchronized long getMasterOffset() {
        return masterOffset;
    }

    public static synchronized int waitForReplicas(long offset, int required, long timeout)
            throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeout;

        while (true) {
            int count = (int) replicaOffsets.values().stream()
                    .filter(replicaOffset -> replicaOffset >= offset)
                    .count();


            if (count >= required || System.currentTimeMillis() >= deadline)
                return count;

            ReplicationManager.class.wait(
                    Math.max(1, deadline - System.currentTimeMillis())
            );
        }
    }
}