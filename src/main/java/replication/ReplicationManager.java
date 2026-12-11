package replication;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

public class ReplicationManager {

    private static final CopyOnWriteArrayList<OutputStream> replicas = new CopyOnWriteArrayList<>();
    private static final Map<OutputStream, Long> replicaOffsets = new ConcurrentHashMap<>();
    private static final Object propagationLock = new Object();
    private static long masterOffset = 0;

    public static void addReplica(OutputStream outputStream) {
        if (outputStream == null) throw new IllegalArgumentException("Replica output cannot be null");

        synchronized (propagationLock) {
            if (!replicaOffsets.containsKey(outputStream)) {
                replicaOffsets.put(outputStream, 0L);
                replicas.addIfAbsent(outputStream);
            }
        }
    }

    public static void removeReplica(OutputStream outputStream) {
        if (outputStream == null) return;

        synchronized (propagationLock) {
            replicas.remove(outputStream);
            replicaOffsets.remove(outputStream);

            synchronized (ReplicationManager.class) {
                ReplicationManager.class.notifyAll();
            }
        }
    }

    public static void propagateCommand(List<String> args) {
        propagateCommand(args, true);
    }

    public static void propagateCommand(List<String> args, boolean updateOffset) {
        if (args == null || args.isEmpty())
            throw new IllegalArgumentException("Invalid replication command");

        List<String> commandArgs = new ArrayList<>(args);

        for (String arg : commandArgs)
            if (arg == null) throw new IllegalArgumentException("Null command argument");

        synchronized (propagationLock) {
            StringBuilder command = new StringBuilder("*").append(commandArgs.size()).append("\r\n");

            for (String arg : commandArgs) {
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
                    removeReplica(replica);
                }
            }
        }
    }

    public static synchronized void acknowledge(OutputStream replica, long offset) {
        if (replica == null || offset < 0)
            throw new IllegalArgumentException("Invalid replica acknowledgement");

        replicaOffsets.computeIfPresent(replica, (key, current) -> Math.max(current, offset));
        ReplicationManager.class.notifyAll();
    }

    public static synchronized long getMasterOffset() {
        return masterOffset;
    }

    public static synchronized int waitForReplicas(long offset, int required, long timeout)
            throws InterruptedException {

        if (offset < 0 || required < 0 || timeout < 0)
            throw new IllegalArgumentException("Invalid WAIT arguments");

        long start = System.nanoTime();
        long timeoutNanos = TimeUnit.MILLISECONDS.toNanos(timeout);

        while (true) {
            int count = (int) replicaOffsets.values().stream()
                    .filter(replicaOffset -> replicaOffset >= offset)
                    .count();

            if (count >= required) return count;

            long remaining = timeoutNanos - (System.nanoTime() - start);
            if (remaining <= 0) return count;

            long millis = remaining / 1_000_000;
            int nanos = (int) (remaining % 1_000_000);

            ReplicationManager.class.wait(millis, nanos);
        }
    }
}