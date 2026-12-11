package handler;

import config.PersistenceConfig;
import config.ServerConfig;
import replication.ReplicationManager;
import server.ConnectionThread;
import storage.*;
import utils.AOFWriter;
import utils.globtoRegex;

import java.io.*;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.*;
import java.util.concurrent.*;
import java.util.regex.Pattern;

public class CommandHandler {

    private static final ScheduledExecutorService scheduler =
            Executors.newSingleThreadScheduledExecutor(r -> {
                Thread t = new Thread(r, "redis-key-expiration");
                t.setDaemon(true);
                return t;
            });

    private static final String REPLICATION_ID =
            "8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb";

    private static final double MIN_LAT = -85.05112878;
    private static final double MAX_LAT = 85.05112878;
    private static final double MIN_LON = -180.0;
    private static final double MAX_LON = 180.0;
    private static final double EARTH_RADIUS_IN_METERS = 6372797.560856;
    private static final int GEOHASH_STEP = 26;
    private static final double GEOHASH_SCALE = 1L << GEOHASH_STEP;

    public static void handle(
            List<String> args,
            OutputStream out,
            boolean[] inTransaction,
            List<List<String>> transactionQueue,
            Map<String, Long> watchedKeys,
            ConnectionThread connection
    ) throws IOException, InterruptedException, NoSuchAlgorithmException {

        if (args == null || args.isEmpty())
            throw new IOException("Empty command");

        if (out == null)
            throw new IOException("OutputStream cannot be null");

        if (inTransaction == null || transactionQueue == null || watchedKeys == null)
            throw new IOException("Invalid transaction state");

        String command = args.get(0).toUpperCase(Locale.ROOT);

        if (DataSignatures.clientSubscriptions.containsKey(out)
                && !Set.of("SUBSCRIBE", "UNSUBSCRIBE", "PING").contains(command)) {
            out.write(("-ERR Can't execute '" + command.toLowerCase(Locale.ROOT)
                    + "' in subscribed mode\r\n").getBytes(StandardCharsets.UTF_8));
            out.flush();
            return;
        }

        if (inTransaction[0] &&
                !Set.of("EXEC", "DISCARD", "MULTI", "WATCH", "UNWATCH").contains(command)) {
            transactionQueue.add(new ArrayList<>(args));
            out.write("+QUEUED\r\n".getBytes(StandardCharsets.UTF_8));
            out.flush();
            return;
        }

        try {
            switch (command) {

                // BASIC COMMANDS

                case "PING": {
                    if (DataSignatures.clientSubscriptions.containsKey(out)) {
                        String message = args.size() > 1 ? args.get(1) : "";

                        out.write(("*2\r\n$4\r\npong\r\n$"
                                + message.getBytes(StandardCharsets.UTF_8).length
                                + "\r\n" + message + "\r\n")
                                .getBytes(StandardCharsets.UTF_8));

                    } else if (args.size() == 1) {
                        out.write("+PONG\r\n".getBytes(StandardCharsets.UTF_8));

                    } else {
                        if (args.size() < 2)
                            throw new IllegalArgumentException("Wrong number of arguments");

                        byte[] bytes = args.get(1).getBytes(StandardCharsets.UTF_8);

                        out.write(("$" + bytes.length + "\r\n")
                                .getBytes(StandardCharsets.UTF_8));
                        out.write(bytes);
                        out.write("\r\n".getBytes(StandardCharsets.UTF_8));
                    }
                    break;
                }

                case "ECHO": {
                    if (args.size() < 2)
                        throw new IllegalArgumentException("Wrong number of arguments");

                    byte[] bytes = args.get(1).getBytes(StandardCharsets.UTF_8);

                    out.write(("$" + bytes.length + "\r\n")
                            .getBytes(StandardCharsets.UTF_8));
                    out.write(bytes);
                    out.write("\r\n".getBytes(StandardCharsets.UTF_8));
                    break;
                }

                case "QUIT": {
                    out.write("+OK\r\n".getBytes(StandardCharsets.UTF_8));
                    break;
                }

                case "REPLCONF": {
                    if (args.size() < 2)
                        throw new IllegalArgumentException("Wrong number of arguments");

                    if (args.get(1).equalsIgnoreCase("ACK")) {
                        if (args.size() < 3)
                            throw new IllegalArgumentException("Wrong number of arguments");

                        ReplicationManager.acknowledge(
                                out, Long.parseLong(args.get(2))
                        );
                    } else {
                        out.write("+OK\r\n".getBytes(StandardCharsets.UTF_8));
                    }
                    break;
                }

                case "PSYNC": {
                    long offset = ReplicationManager.getMasterOffset();

                    byte[] emptyRDB = Base64.getDecoder().decode(
                            "UkVESVMwMDEx+glyZWRpcy12ZXIFNy4yLjD6CnJlZGlzLWJpdHPAQPoFY3RpbWXCbQi8ZfoIdXNlZC1tZW3CsMQQAPoIYW9mLWJhc2XAAP/wbjv+wP9aog=="
                    );

                    out.write(("+FULLRESYNC " + REPLICATION_ID + " " + offset + "\r\n")
                            .getBytes(StandardCharsets.UTF_8));

                    out.write(("$" + emptyRDB.length + "\r\n")
                            .getBytes(StandardCharsets.UTF_8));

                    out.write(emptyRDB);
                    out.flush();

                    ReplicationManager.addReplica(out);
                    break;
                }

                // STRING COMMANDS

                case "SET": {
                    if (args.size() != 3 && args.size() != 5)
                        throw new IllegalArgumentException("Wrong number of arguments for SET");

                    String key = args.get(1);
                    String value = args.get(2);
                    long ttlMillis = -1;

                    if (args.size() == 5) {
                        long ttl = Long.parseLong(args.get(4));

                        if (ttl <= 0)
                            throw new IllegalArgumentException("Invalid expire time in SET");

                        if (args.get(3).equalsIgnoreCase("EX"))
                            ttlMillis = Math.multiplyExact(ttl, 1000);
                        else if (args.get(3).equalsIgnoreCase("PX"))
                            ttlMillis = ttl;
                        else
                            throw new IllegalArgumentException("Invalid SET expiration option");
                    }

                    long version;

                    synchronized (DataSignatures.keyVersions) {
                        DataSignatures.cache.put(key, value);
                        DataSignatures.markModified(key);
                        version = DataSignatures.keyVersions.get(key);
                    }

                    if (ttlMillis >= 0) {
                        long expectedVersion = version;

                        scheduler.schedule(() -> {
                            synchronized (DataSignatures.keyVersions) {
                                if (Objects.equals(
                                        DataSignatures.keyVersions.get(key),
                                        expectedVersion
                                ) && DataSignatures.cache.remove(key, value)) {
                                    DataSignatures.markModified(key);
                                }
                            }
                        }, ttlMillis, TimeUnit.MILLISECONDS);
                    }

                    AOFWriter.append(args);

                    if (!ServerConfig.isReplica && !PersistenceConfig.isReplaying())
                        ReplicationManager.propagateCommand(args);

                    out.write("+OK\r\n".getBytes(StandardCharsets.UTF_8));
                    break;
                }

                case "GET": {
                    if (args.size() < 2)
                        throw new IllegalArgumentException("Wrong number of arguments");

                    String value = DataSignatures.cache.get(args.get(1));

                    if (value == null) {
                        out.write("$-1\r\n".getBytes(StandardCharsets.UTF_8));
                    } else {
                        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);

                        out.write(("$" + bytes.length + "\r\n")
                                .getBytes(StandardCharsets.UTF_8));
                        out.write(bytes);
                        out.write("\r\n".getBytes(StandardCharsets.UTF_8));
                    }
                    break;
                }

                case "INCR": {
                    if (args.size() < 2)
                        throw new IllegalArgumentException("Wrong number of arguments");

                    String key = args.get(1);
                    long value;

                    synchronized (DataSignatures.keyVersions) {
                        String current = DataSignatures.cache.get(key);

                        try {
                            value = current == null
                                    ? 1L
                                    : Math.addExact(Long.parseLong(current), 1L);

                        } catch (NumberFormatException | ArithmeticException e) {
                            out.write("-ERR value is not an integer or out of range\r\n"
                                    .getBytes(StandardCharsets.UTF_8));
                            break;
                        }

                        DataSignatures.cache.put(key, String.valueOf(value));
                        DataSignatures.markModified(key);
                    }

                    AOFWriter.append(args);

                    if (!ServerConfig.isReplica && !PersistenceConfig.isReplaying())
                        ReplicationManager.propagateCommand(args);

                    out.write((":" + value + "\r\n").getBytes(StandardCharsets.UTF_8));
                    break;
                }

                // LIST COMMANDS

                case "RPUSH":
                case "LPUSH": {
                    if (args.size() < 3)
                        throw new IllegalArgumentException("Wrong number of arguments");

                    String key = args.get(1);

                    List<String> list = DataSignatures.listKeys.computeIfAbsent(
                            key, k -> new ArrayList<>()
                    );

                    int size;

                    synchronized (DataSignatures.keyVersions) {
                        synchronized (list) {
                            for (int i = 2; i < args.size(); i++) {
                                if (command.equals("RPUSH"))
                                    list.add(args.get(i));
                                else
                                    list.add(0, args.get(i));
                            }

                            DataSignatures.markModified(key);
                            list.notifyAll();
                            size = list.size();
                        }
                    }

                    AOFWriter.append(args);

                    if (!ServerConfig.isReplica && !PersistenceConfig.isReplaying())
                        ReplicationManager.propagateCommand(args);

                    out.write((":" + size + "\r\n").getBytes(StandardCharsets.UTF_8));
                    break;
                }

                case "LLEN": {
                    if (args.size() < 2)
                        throw new IllegalArgumentException("Wrong number of arguments");

                    List<String> list = DataSignatures.listKeys.get(args.get(1));
                    int size = 0;

                    if (list != null) {
                        synchronized (list) {
                            size = list.size();
                        }
                    }

                    out.write((":" + size + "\r\n").getBytes(StandardCharsets.UTF_8));
                    break;
                }

                case "LRANGE": {
                    if (args.size() < 4)
                        throw new IllegalArgumentException("Wrong number of arguments");

                    List<String> list = DataSignatures.listKeys.get(args.get(1));
                    List<String> result = new ArrayList<>();

                    if (list != null) {
                        synchronized (list) {
                            int size = list.size();
                            int start = Integer.parseInt(args.get(2));
                            int stop = Integer.parseInt(args.get(3));

                            if (start < 0) start += size;
                            if (stop < 0) stop += size;

                            start = Math.max(0, start);
                            stop = Math.min(size - 1, stop);

                            for (int i = start; i <= stop && i < size; i++) {
                                if (i >= 0)
                                    result.add(list.get(i));
                            }
                        }
                    }

                    StringBuilder response = new StringBuilder("*")
                            .append(result.size()).append("\r\n");

                    for (String value : result) {
                        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
                        response.append("$").append(bytes.length).append("\r\n")
                                .append(value).append("\r\n");
                    }

                    out.write(response.toString().getBytes(StandardCharsets.UTF_8));
                    break;
                }

                case "LPOP": {
                    if (args.size() < 2 || args.size() > 3)
                        throw new IllegalArgumentException("Wrong number of arguments for LPOP");

                    String key = args.get(1);
                    List<String> list = DataSignatures.listKeys.get(key);

                    if (args.size() == 3) {
                        int count = Integer.parseInt(args.get(2));

                        if (count < 0)
                            throw new IllegalArgumentException("Count cannot be negative");

                        if (list == null || count == 0) {
                            out.write("*0\r\n".getBytes(StandardCharsets.UTF_8));
                            break;
                        }

                        List<String> removed = new ArrayList<>();

                        synchronized (DataSignatures.keyVersions) {
                            synchronized (list) {
                                for (int i = 0; i < count && !list.isEmpty(); i++)
                                    removed.add(list.remove(0));

                                if (!removed.isEmpty())
                                    DataSignatures.markModified(key);
                            }
                        }

                        if (!removed.isEmpty()) {
                            AOFWriter.append(args);

                            if (!ServerConfig.isReplica && !PersistenceConfig.isReplaying())
                                ReplicationManager.propagateCommand(args);
                        }

                        StringBuilder response = new StringBuilder("*")
                                .append(removed.size()).append("\r\n");

                        for (String value : removed) {
                            byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
                            response.append("$").append(bytes.length).append("\r\n")
                                    .append(value).append("\r\n");
                        }

                        out.write(response.toString().getBytes(StandardCharsets.UTF_8));
                        break;
                    }

                    if (list == null) {
                        out.write("$-1\r\n".getBytes(StandardCharsets.UTF_8));
                        break;
                    }

                    String element = null;

                    synchronized (DataSignatures.keyVersions) {
                        synchronized (list) {
                            if (!list.isEmpty()) {
                                element = list.remove(0);
                                DataSignatures.markModified(key);
                            }
                        }
                    }

                    if (element == null) {
                        out.write("$-1\r\n".getBytes(StandardCharsets.UTF_8));
                        break;
                    }

                    AOFWriter.append(args);

                    if (!ServerConfig.isReplica && !PersistenceConfig.isReplaying())
                        ReplicationManager.propagateCommand(args);

                    byte[] bytes = element.getBytes(StandardCharsets.UTF_8);

                    out.write(("$" + bytes.length + "\r\n")
                            .getBytes(StandardCharsets.UTF_8));
                    out.write(bytes);
                    out.write("\r\n".getBytes(StandardCharsets.UTF_8));
                    break;
                }

                case "BLPOP": {
                    if (args.size() != 3)
                        throw new IllegalArgumentException("Wrong number of arguments for BLPOP");

                    String key = args.get(1);
                    double timeout = Double.parseDouble(args.get(2));

                    if (!Double.isFinite(timeout) || timeout < 0)
                        throw new IllegalArgumentException("Invalid timeout");

                    if (timeout > Long.MAX_VALUE / 1_000_000_000.0)
                        throw new IllegalArgumentException("Timeout too large");

                    long timeoutNanos = (long) (timeout * 1_000_000_000.0);
                    long startTime = System.nanoTime();

                    List<String> list = DataSignatures.listKeys.computeIfAbsent(
                            key, k -> new ArrayList<>()
                    );

                    String element = null;
                    boolean timedOut = false;

                    while (element == null && !timedOut) {

                        synchronized (list) {
                            while (list.isEmpty()) {
                                if (timeout == 0) {
                                    list.wait();
                                } else {
                                    long remaining = timeoutNanos -
                                            (System.nanoTime() - startTime);

                                    if (remaining <= 0) {
                                        timedOut = true;
                                        break;
                                    }

                                    list.wait(
                                            remaining / 1_000_000,
                                            (int) (remaining % 1_000_000)
                                    );
                                }
                            }
                        }

                        if (timedOut)
                            break;

                        // Maintain the same lock ordering as RPUSH and LPUSH.
                        synchronized (DataSignatures.keyVersions) {
                            synchronized (list) {
                                if (!list.isEmpty()) {
                                    element = list.remove(0);
                                    DataSignatures.markModified(key);
                                }
                            }
                        }

                        // Another consumer may have taken the element.
                        // In that case, retry the wait loop.
                    }

                    if (element == null) {
                        out.write("*-1\r\n".getBytes(StandardCharsets.UTF_8));
                        break;
                    }

                    // Replicas should receive the deterministic LPOP operation.
                    List<String> persistedArgs = List.of("LPOP", key);

                    AOFWriter.append(persistedArgs);

                    if (!ServerConfig.isReplica && !PersistenceConfig.isReplaying())
                        ReplicationManager.propagateCommand(persistedArgs);

                    byte[] keyBytes = key.getBytes(StandardCharsets.UTF_8);
                    byte[] elementBytes = element.getBytes(StandardCharsets.UTF_8);

                    out.write("*2\r\n".getBytes(StandardCharsets.UTF_8));

                    out.write(("$" + keyBytes.length + "\r\n")
                            .getBytes(StandardCharsets.UTF_8));
                    out.write(keyBytes);
                    out.write("\r\n".getBytes(StandardCharsets.UTF_8));

                    out.write(("$" + elementBytes.length + "\r\n")
                            .getBytes(StandardCharsets.UTF_8));
                    out.write(elementBytes);
                    out.write("\r\n".getBytes(StandardCharsets.UTF_8));

                    break;
                }

                // TYPE

                case "TYPE": {
                    if (args.size() < 2)
                        throw new IllegalArgumentException("Wrong number of arguments");

                    String key = args.get(1);

                    String type =
                            DataSignatures.cache.containsKey(key) ? "string" :
                                    DataSignatures.listKeys.containsKey(key) ? "list" :
                                            DataSignatures.streams.containsKey(key) ? "stream" :
                                                    DataSignatures.sortedSets.containsKey(key) ? "zset" :
                                                            "none";

                    out.write(("+" + type + "\r\n").getBytes(StandardCharsets.UTF_8));
                    break;
                }

                // STREAM COMMANDS

                case "XADD": {
                    if (args.size() < 5 || (args.size() - 3) % 2 != 0)
                        throw new IllegalArgumentException("Wrong number of arguments for XADD");

                    String key = args.get(1);
                    String id = args.get(2);

                    Map<String, String> fields = new LinkedHashMap<>();

                    for (int i = 3; i < args.size(); i += 2)
                        fields.put(args.get(i), args.get(i + 1));

                    List<StreamEntry> stream = DataSignatures.streams.computeIfAbsent(
                            key, k -> new ArrayList<>()
                    );

                    synchronized (DataSignatures.keyVersions) {
                        synchronized (stream) {
                            String lastId = stream.isEmpty()
                                    ? null
                                    : stream.get(stream.size() - 1).id();

                            long lastMs = -1;
                            long lastSeq = -1;

                            if (lastId != null) {
                                String[] lastParts = lastId.split("-", -1);

                                if (lastParts.length == 1) {
                                    lastMs = Long.parseLong(lastParts[0]);
                                    lastSeq = 0;
                                } else if (lastParts.length == 2) {
                                    lastMs = Long.parseLong(lastParts[0]);
                                    lastSeq = Long.parseLong(lastParts[1]);
                                } else {
                                    throw new IllegalArgumentException("Invalid stream ID");
                                }
                            }

                            if (id.equals("*") || id.endsWith("-*")) {
                                long timestamp = id.equals("*")
                                        ? System.currentTimeMillis()
                                        : Long.parseLong(id.substring(0, id.length() - 2));

                                if (timestamp < 0 || timestamp < lastMs)
                                    throw new IllegalArgumentException(
                                            "The ID specified in XADD is equal or smaller than the target stream top item"
                                    );

                                long sequence = timestamp == 0 ? 1 : 0;

                                if (timestamp == lastMs)
                                    sequence = Math.addExact(lastSeq, 1);

                                id = timestamp + "-" + sequence;
                            }

                            String[] parts = id.split("-", -1);

                            long milliseconds;
                            long sequence;

                            if (parts.length == 1) {
                                milliseconds = Long.parseLong(parts[0]);
                                sequence = 0;
                            } else if (parts.length == 2) {
                                milliseconds = Long.parseLong(parts[0]);
                                sequence = Long.parseLong(parts[1]);
                            } else {
                                throw new IllegalArgumentException("Invalid stream ID");
                            }

                            if (milliseconds < 0 || sequence < 0)
                                throw new IllegalArgumentException("Invalid stream ID");

                            if (milliseconds == 0 && sequence == 0)
                                throw new IllegalArgumentException(
                                        "The ID specified in XADD must be greater than 0-0"
                                );

                            if (lastId != null) {
                                if (milliseconds < lastMs ||
                                        (milliseconds == lastMs && sequence <= lastSeq)) {
                                    throw new IllegalArgumentException(
                                            "The ID specified in XADD is equal or smaller than the target stream top item"
                                    );
                                }
                            }

                            stream.add(new StreamEntry(id, fields));
                            DataSignatures.markModified(key);
                            stream.notifyAll();
                        }
                    }

                    List<String> persistedArgs = new ArrayList<>(args);
                    persistedArgs.set(2, id);

                    AOFWriter.append(persistedArgs);

                    if (!ServerConfig.isReplica && !PersistenceConfig.isReplaying())
                        ReplicationManager.propagateCommand(persistedArgs);

                    byte[] bytes = id.getBytes(StandardCharsets.UTF_8);

                    out.write(("$" + bytes.length + "\r\n")
                            .getBytes(StandardCharsets.UTF_8));
                    out.write(bytes);
                    out.write("\r\n".getBytes(StandardCharsets.UTF_8));
                    break;
                }

                case "XRANGE": {
                    if (args.size() < 4)
                        throw new IllegalArgumentException("Wrong number of arguments");

                    String key = args.get(1);
                    String start = args.get(2);
                    String end = args.get(3);

                    List<StreamEntry> stream = DataSignatures.streams.get(key);
                    List<StreamEntry> matches = new ArrayList<>();

                    long startMs = Long.MIN_VALUE, startSeq = Long.MIN_VALUE;
                    long endMs = Long.MAX_VALUE, endSeq = Long.MAX_VALUE;

                    if (!start.equals("-")) {
                        String[] p = start.split("-", -1);
                        if (p.length == 1) {
                            startMs = Long.parseLong(p[0]);
                            startSeq = 0;
                        } else if (p.length == 2) {
                            startMs = Long.parseLong(p[0]);
                            startSeq = Long.parseLong(p[1]);
                        } else {
                            throw new IllegalArgumentException("Invalid stream ID");
                        }
                    }

                    if (!end.equals("+")) {
                        String[] p = end.split("-", -1);
                        if (p.length == 1) {
                            endMs = Long.parseLong(p[0]);
                            endSeq = Long.MAX_VALUE;
                        } else if (p.length == 2) {
                            endMs = Long.parseLong(p[0]);
                            endSeq = Long.parseLong(p[1]);
                        } else {
                            throw new IllegalArgumentException("Invalid stream ID");
                        }
                    }

                    if (stream != null) {
                        synchronized (stream) {
                            for (StreamEntry entry : stream) {
                                String[] p = entry.id().split("-", -1);

                                long ms = Long.parseLong(p[0]);
                                long seq = p.length == 1
                                        ? 0
                                        : Long.parseLong(p[1]);

                                boolean afterStart =
                                        ms > startMs ||
                                                (ms == startMs && seq >= startSeq);

                                boolean beforeEnd =
                                        ms < endMs ||
                                                (ms == endMs && seq <= endSeq);

                                if (afterStart && beforeEnd)
                                    matches.add(entry);
                            }
                        }
                    }

                    StringBuilder response = new StringBuilder("*")
                            .append(matches.size()).append("\r\n");

                    for (StreamEntry entry : matches) {
                        byte[] idBytes = entry.id().getBytes(StandardCharsets.UTF_8);

                        response.append("*2\r\n$")
                                .append(idBytes.length).append("\r\n")
                                .append(entry.id()).append("\r\n");

                        response.append("*")
                                .append(entry.fields().size() * 2)
                                .append("\r\n");

                        for (Map.Entry<String, String> field : entry.fields().entrySet()) {
                            byte[] fieldBytes = field.getKey().getBytes(StandardCharsets.UTF_8);
                            byte[] valueBytes = field.getValue().getBytes(StandardCharsets.UTF_8);

                            response.append("$").append(fieldBytes.length).append("\r\n")
                                    .append(field.getKey()).append("\r\n")
                                    .append("$").append(valueBytes.length).append("\r\n")
                                    .append(field.getValue()).append("\r\n");
                        }
                    }

                    out.write(response.toString().getBytes(StandardCharsets.UTF_8));
                    break;
                }

                case "XREAD": {
                    if (args.size() < 2)
                        throw new IllegalArgumentException("Invalid XREAD syntax");

                    boolean blocking = args.get(1).equalsIgnoreCase("BLOCK");

                    if (blocking) {
                        if (args.size() != 6 ||
                                !args.get(3).equalsIgnoreCase("STREAMS"))
                            throw new IllegalArgumentException("Invalid XREAD BLOCK syntax");

                        long timeout = Long.parseLong(args.get(2));

                        if (timeout < 0)
                            throw new IllegalArgumentException("Invalid XREAD timeout");

                        String key = args.get(4);
                        String startId = args.get(5);

                        List<StreamEntry> stream = DataSignatures.streams.computeIfAbsent(
                                key, k -> new ArrayList<>()
                        );

                        long startTime = System.nanoTime();

                        List<StreamEntry> result = new ArrayList<>();

                        synchronized (stream) {
                            if (startId.equals("$")) {
                                startId = stream.isEmpty()
                                        ? "0-0"
                                        : stream.get(stream.size() - 1).id();
                            }

                            String[] comparisonParts = startId.split("-", -1);

                            long comparisonMs = Long.parseLong(comparisonParts[0]);
                            long comparisonSeq = comparisonParts.length == 1
                                    ? 0
                                    : Long.parseLong(comparisonParts[1]);

                            while (true) {
                                result = new ArrayList<>();

                                for (StreamEntry entry : stream) {
                                    String[] p = entry.id().split("-", -1);

                                    long ms = Long.parseLong(p[0]);
                                    long seq = p.length == 1
                                            ? 0
                                            : Long.parseLong(p[1]);

                                    if (ms > comparisonMs ||
                                            (ms == comparisonMs && seq > comparisonSeq))
                                        result.add(entry);
                                }

                                if (!result.isEmpty())
                                    break;

                                if (timeout == 0) {
                                    stream.wait();
                                } else {
                                    long elapsed =
                                            (System.nanoTime() - startTime) / 1_000_000;

                                    long remaining = timeout - elapsed;

                                    if (remaining <= 0)
                                        break;

                                    stream.wait(remaining);
                                }
                            }
                        }

                        if (result.isEmpty()) {
                            out.write("*-1\r\n".getBytes(StandardCharsets.UTF_8));
                            break;
                        }

                        StringBuilder response = new StringBuilder("*1\r\n")
                                .append("*2\r\n");

                        byte[] keyBytes = key.getBytes(StandardCharsets.UTF_8);

                        response.append("$").append(keyBytes.length).append("\r\n")
                                .append(key).append("\r\n");

                        response.append("*").append(result.size()).append("\r\n");

                        for (StreamEntry entry : result) {
                            byte[] idBytes = entry.id().getBytes(StandardCharsets.UTF_8);

                            response.append("*2\r\n$")
                                    .append(idBytes.length).append("\r\n")
                                    .append(entry.id()).append("\r\n");

                            response.append("*")
                                    .append(entry.fields().size() * 2)
                                    .append("\r\n");

                            for (Map.Entry<String, String> field : entry.fields().entrySet()) {
                                byte[] fieldBytes = field.getKey().getBytes(StandardCharsets.UTF_8);
                                byte[] valueBytes = field.getValue().getBytes(StandardCharsets.UTF_8);

                                response.append("$").append(fieldBytes.length).append("\r\n")
                                        .append(field.getKey()).append("\r\n")
                                        .append("$").append(valueBytes.length).append("\r\n")
                                        .append(field.getValue()).append("\r\n");
                            }
                        }

                        out.write(response.toString().getBytes(StandardCharsets.UTF_8));
                        break;
                    }

                    if (!args.get(1).equalsIgnoreCase("STREAMS"))
                        throw new IllegalArgumentException("Invalid XREAD syntax");

                    if (args.size() < 4 || (args.size() - 2) % 2 != 0)
                        throw new IllegalArgumentException("Invalid XREAD syntax");

                    int count = (args.size() - 2) / 2;

                    List<String> keys = args.subList(2, 2 + count);
                    List<String> ids = args.subList(2 + count, args.size());

                    Map<String, List<StreamEntry>> found = new LinkedHashMap<>();

                    for (int i = 0; i < count; i++) {
                        String key = keys.get(i);
                        String startId = ids.get(i);

                        List<StreamEntry> stream = DataSignatures.streams.get(key);

                        if (stream == null)
                            continue;

                        synchronized (stream) {
                            if (startId.equals("$")) {
                                startId = stream.isEmpty()
                                        ? "0-0"
                                        : stream.get(stream.size() - 1).id();
                            }

                            String[] comparisonParts = startId.split("-", -1);

                            long comparisonMs = Long.parseLong(comparisonParts[0]);
                            long comparisonSeq = comparisonParts.length == 1
                                    ? 0
                                    : Long.parseLong(comparisonParts[1]);

                            List<StreamEntry> matches = new ArrayList<>();

                            for (StreamEntry entry : stream) {
                                String[] p = entry.id().split("-", -1);

                                long ms = Long.parseLong(p[0]);
                                long seq = p.length == 1
                                        ? 0
                                        : Long.parseLong(p[1]);

                                if (ms > comparisonMs ||
                                        (ms == comparisonMs && seq > comparisonSeq))
                                    matches.add(entry);
                            }

                            if (!matches.isEmpty())
                                found.put(key, matches);
                        }
                    }

                    StringBuilder response = new StringBuilder("*")
                            .append(found.size()).append("\r\n");

                    for (Map.Entry<String, List<StreamEntry>> streamEntry : found.entrySet()) {
                        String key = streamEntry.getKey();
                        List<StreamEntry> entries = streamEntry.getValue();

                        byte[] keyBytes = key.getBytes(StandardCharsets.UTF_8);

                        response.append("*2\r\n$")
                                .append(keyBytes.length).append("\r\n")
                                .append(key).append("\r\n");

                        response.append("*").append(entries.size()).append("\r\n");

                        for (StreamEntry entry : entries) {
                            byte[] idBytes = entry.id().getBytes(StandardCharsets.UTF_8);

                            response.append("*2\r\n$")
                                    .append(idBytes.length).append("\r\n")
                                    .append(entry.id()).append("\r\n");

                            response.append("*")
                                    .append(entry.fields().size() * 2)
                                    .append("\r\n");

                            for (Map.Entry<String, String> field : entry.fields().entrySet()) {
                                byte[] fieldBytes = field.getKey().getBytes(StandardCharsets.UTF_8);
                                byte[] valueBytes = field.getValue().getBytes(StandardCharsets.UTF_8);

                                response.append("$").append(fieldBytes.length).append("\r\n")
                                        .append(field.getKey()).append("\r\n")
                                        .append("$").append(valueBytes.length).append("\r\n")
                                        .append(field.getValue()).append("\r\n");
                            }
                        }
                    }

                    out.write(response.toString().getBytes(StandardCharsets.UTF_8));
                    break;
                }

                // TRANSACTIONS

                case "MULTI": {
                    if (inTransaction[0]) {
                        out.write("-ERR MULTI calls cannot be nested\r\n"
                                .getBytes(StandardCharsets.UTF_8));
                        break;
                    }

                    inTransaction[0] = true;
                    transactionQueue.clear();

                    out.write("+OK\r\n".getBytes(StandardCharsets.UTF_8));
                    break;
                }

                case "EXEC": {
                    if (!inTransaction[0]) {
                        out.write("-ERR EXEC without MULTI\r\n"
                                .getBytes(StandardCharsets.UTF_8));
                        break;
                    }

                    List<List<String>> commands = new ArrayList<>(transactionQueue);
                    ByteArrayOutputStream temp = new ByteArrayOutputStream();

                    boolean modified = false;

                    try {
                        synchronized (DataSignatures.keyVersions) {

                            // Validate WATCH conditions.
                            for (Map.Entry<String, Long> entry : watchedKeys.entrySet()) {
                                long currentVersion = DataSignatures.keyVersions
                                        .getOrDefault(entry.getKey(), 0L);

                                if (currentVersion != entry.getValue()) {
                                    modified = true;
                                    break;
                                }
                            }

                            if (!modified) {
                                for (List<String> cmd : commands) {

                                    // Blocking commands must not block inside MULTI/EXEC.
                                    if (cmd.get(0).equalsIgnoreCase("BLPOP")
                                            && cmd.size() == 3) {

                                        double timeout;

                                        try {
                                            timeout = Double.parseDouble(cmd.get(2));
                                        } catch (NumberFormatException e) {
                                            handle(
                                                    cmd, temp,
                                                    new boolean[]{false},
                                                    new ArrayList<>(),
                                                    watchedKeys,
                                                    connection
                                            );
                                            continue;
                                        }

                                        if (!Double.isFinite(timeout) || timeout < 0 ||
                                                timeout > Long.MAX_VALUE / 1_000_000_000.0) {

                                            handle(
                                                    cmd, temp,
                                                    new boolean[]{false},
                                                    new ArrayList<>(),
                                                    watchedKeys,
                                                    connection
                                            );
                                            continue;
                                        }

                                        String key = cmd.get(1);
                                        List<String> list = DataSignatures.listKeys.get(key);

                                        String element = null;

                                        if (list != null) {
                                            synchronized (list) {
                                                if (!list.isEmpty()) {
                                                    element = list.remove(0);
                                                    DataSignatures.markModified(key);
                                                }
                                            }
                                        }

                                        if (element == null) {
                                            temp.write("*-1\r\n".getBytes(StandardCharsets.UTF_8));
                                        } else {
                                            // Persist and replicate the deterministic pop.
                                            List<String> persistedArgs = List.of("LPOP", key);

                                            AOFWriter.append(persistedArgs);

                                            if (!ServerConfig.isReplica &&
                                                    !PersistenceConfig.isReplaying())
                                                ReplicationManager.propagateCommand(persistedArgs);

                                            byte[] keyBytes = key.getBytes(StandardCharsets.UTF_8);
                                            byte[] elementBytes = element.getBytes(StandardCharsets.UTF_8);

                                            temp.write("*2\r\n".getBytes(StandardCharsets.UTF_8));

                                            temp.write(("$" + keyBytes.length + "\r\n")
                                                    .getBytes(StandardCharsets.UTF_8));
                                            temp.write(keyBytes);
                                            temp.write("\r\n".getBytes(StandardCharsets.UTF_8));

                                            temp.write(("$" + elementBytes.length + "\r\n")
                                                    .getBytes(StandardCharsets.UTF_8));
                                            temp.write(elementBytes);
                                            temp.write("\r\n".getBytes(StandardCharsets.UTF_8));
                                        }

                                    } else {
                                        // Execute the queued command.
                                        handle(
                                                cmd,
                                                temp,
                                                new boolean[]{false},
                                                new ArrayList<>(),
                                                watchedKeys,
                                                connection
                                        );
                                    }
                                }
                            }
                        }

                        if (modified) {
                            out.write("*-1\r\n".getBytes(StandardCharsets.UTF_8));
                        } else {
                            out.write(("*" + commands.size() + "\r\n")
                                    .getBytes(StandardCharsets.UTF_8));

                            out.write(temp.toByteArray());
                        }

                    } finally {
                        transactionQueue.clear();
                        watchedKeys.clear();
                        inTransaction[0] = false;
                    }

                    break;
                }

                case "DISCARD": {
                    if (!inTransaction[0]) {
                        out.write("-ERR DISCARD without MULTI\r\n"
                                .getBytes(StandardCharsets.UTF_8));
                        break;
                    }

                    transactionQueue.clear();
                    watchedKeys.clear();
                    inTransaction[0] = false;

                    out.write("+OK\r\n".getBytes(StandardCharsets.UTF_8));
                    break;
                }

                case "WATCH": {
                    if (inTransaction[0]) {
                        out.write("-ERR WATCH inside MULTI is not allowed\r\n"
                                .getBytes(StandardCharsets.UTF_8));
                        break;
                    }

                    if (args.size() < 2)
                        throw new IllegalArgumentException("Wrong number of arguments");

                    synchronized (DataSignatures.keyVersions) {
                        for (int i = 1; i < args.size(); i++) {
                            String key = args.get(i);

                            watchedKeys.put(
                                    key,
                                    DataSignatures.keyVersions.getOrDefault(key, 0L)
                            );
                        }
                    }

                    out.write("+OK\r\n".getBytes(StandardCharsets.UTF_8));
                    break;
                }

                case "UNWATCH": {
                    watchedKeys.clear();
                    out.write("+OK\r\n".getBytes(StandardCharsets.UTF_8));
                    break;
                }

                // REPLICATION

                case "INFO": {
                    String info = "";

                    if (args.size() > 1 &&
                            args.get(1).equalsIgnoreCase("replication")) {

                        String role = ServerConfig.isReplica ? "slave" : "master";

                        info = "# Replication\r\n"
                                + "role:" + role + "\r\n"
                                + "connected_slaves:0\r\n"
                                + "master_replid:" + REPLICATION_ID + "\r\n"
                                + "master_repl_offset:"
                                + ReplicationManager.getMasterOffset() + "\r\n";
                    }

                    byte[] bytes = info.getBytes(StandardCharsets.UTF_8);

                    out.write(("$" + bytes.length + "\r\n")
                            .getBytes(StandardCharsets.UTF_8));
                    out.write(bytes);
                    out.write("\r\n".getBytes(StandardCharsets.UTF_8));
                    break;
                }

                case "WAIT": {
                    if (args.size() < 3)
                        throw new IllegalArgumentException("Wrong number of arguments");

                    int required = Integer.parseInt(args.get(1));
                    long timeout = Long.parseLong(args.get(2));

                    if (required < 0 || timeout < 0)
                        throw new IllegalArgumentException("Invalid WAIT arguments");

                    long offset = ReplicationManager.getMasterOffset();

                    ReplicationManager.propagateCommand(
                            List.of("REPLCONF", "GETACK", "*"), false
                    );

                    int count = ReplicationManager.waitForReplicas(
                            offset, required, timeout
                    );

                    out.write((":" + count + "\r\n")
                            .getBytes(StandardCharsets.UTF_8));
                    break;
                }

                // CONFIG

                case "CONFIG": {
                    if (args.size() < 3)
                        throw new IllegalArgumentException("Wrong number of arguments");

                    if (!args.get(1).equalsIgnoreCase("GET"))
                        break;

                    String key = args.get(2).toLowerCase(Locale.ROOT);

                    String value = switch (key) {
                        case "dir" -> PersistenceConfig.getDir();
                        case "dbfilename" -> PersistenceConfig.getDbfilename();
                        case "appendonly" -> PersistenceConfig.getAppendonly();
                        case "appenddirname" -> PersistenceConfig.getAppenddirname();
                        case "appendfilename" -> PersistenceConfig.getAppendfilename();
                        case "appendfsync" -> PersistenceConfig.getAppendfsync();
                        default -> null;
                    };

                    if (value == null) {
                        out.write("*0\r\n".getBytes(StandardCharsets.UTF_8));
                    } else {
                        byte[] keyBytes = key.getBytes(StandardCharsets.UTF_8);
                        byte[] valueBytes = value.getBytes(StandardCharsets.UTF_8);

                        StringBuilder response = new StringBuilder("*2\r\n")
                                .append("$").append(keyBytes.length).append("\r\n")
                                .append(key).append("\r\n")
                                .append("$").append(valueBytes.length).append("\r\n")
                                .append(value).append("\r\n");

                        out.write(response.toString().getBytes(StandardCharsets.UTF_8));
                    }
                    break;
                }

                // KEYS

                case "KEYS": {
                    if (args.size() < 2)
                        throw new IllegalArgumentException("Wrong number of arguments");

                    Set<String> keys = new HashSet<>();

                    keys.addAll(DataSignatures.cache.keySet());
                    keys.addAll(DataSignatures.listKeys.keySet());
                    keys.addAll(DataSignatures.streams.keySet());
                    keys.addAll(DataSignatures.sortedSets.keySet());

                    Pattern regex = Pattern.compile(
                            globtoRegex.globToRegex(args.get(1))
                    );

                    List<String> matches = keys.stream()
                            .filter(key -> regex.matcher(key).matches())
                            .sorted()
                            .toList();

                    StringBuilder response = new StringBuilder("*")
                            .append(matches.size()).append("\r\n");

                    for (String key : matches) {
                        byte[] bytes = key.getBytes(StandardCharsets.UTF_8);

                        response.append("$").append(bytes.length).append("\r\n")
                                .append(key).append("\r\n");
                    }

                    out.write(response.toString().getBytes(StandardCharsets.UTF_8));
                    break;
                }

                // PUB/SUB

                case "SUBSCRIBE": {
                    if (args.size() < 2)
                        throw new IllegalArgumentException("Wrong number of arguments");

                    for (int i = 1; i < args.size(); i++) {
                        String channel = args.get(i);

                        DataSignatures.subscribe(out, channel);

                        int count = DataSignatures.clientSubscriptions.get(out).size();

                        byte[] actionBytes = "subscribe".getBytes(StandardCharsets.UTF_8);
                        byte[] channelBytes = channel.getBytes(StandardCharsets.UTF_8);

                        StringBuilder response = new StringBuilder("*3\r\n")
                                .append("$").append(actionBytes.length).append("\r\n")
                                .append("subscribe").append("\r\n")
                                .append("$").append(channelBytes.length).append("\r\n")
                                .append(channel).append("\r\n")
                                .append(":").append(count).append("\r\n");

                        out.write(response.toString().getBytes(StandardCharsets.UTF_8));
                        out.flush();
                    }
                    break;
                }

                case "UNSUBSCRIBE": {
                    Set<String> channels = DataSignatures.clientSubscriptions
                            .getOrDefault(out, Set.of());

                    List<String> targets = args.size() > 1
                            ? args.subList(1, args.size())
                            : new ArrayList<>(channels);

                    if (targets.isEmpty()) {
                        out.write("*3\r\n$11\r\nunsubscribe\r\n$-1\r\n:0\r\n"
                                .getBytes(StandardCharsets.UTF_8));
                        break;
                    }

                    for (String channel : targets) {
                        DataSignatures.unsubscribe(out, channel);

                        int count = DataSignatures.clientSubscriptions
                                .getOrDefault(out, Set.of()).size();

                        byte[] channelBytes = channel.getBytes(StandardCharsets.UTF_8);

                        StringBuilder response = new StringBuilder("*3\r\n")
                                .append("$11\r\nunsubscribe\r\n")
                                .append("$").append(channelBytes.length).append("\r\n")
                                .append(channel).append("\r\n")
                                .append(":").append(count).append("\r\n");

                        out.write(response.toString().getBytes(StandardCharsets.UTF_8));
                        out.flush();
                    }
                    break;
                }

                case "PUBLISH": {
                    if (args.size() < 3)
                        throw new IllegalArgumentException("Wrong number of arguments");

                    String channel = args.get(1);
                    String message = args.get(2);

                    Set<OutputStream> clients = DataSignatures.subscriptions.get(channel);
                    int delivered = 0;

                    if (clients != null) {
                        byte[] channelBytes = channel.getBytes(StandardCharsets.UTF_8);
                        byte[] messageBytes = message.getBytes(StandardCharsets.UTF_8);

                        String response = "*3\r\n"
                                + "$7\r\nmessage\r\n"
                                + "$" + channelBytes.length + "\r\n"
                                + channel + "\r\n"
                                + "$" + messageBytes.length + "\r\n"
                                + message + "\r\n";

                        byte[] encoded = response.getBytes(StandardCharsets.UTF_8);

                        for (OutputStream client : clients) {
                            try {
                                synchronized (client) {
                                    client.write(encoded);
                                    client.flush();
                                }

                                delivered++;

                            } catch (IOException e) {
                                DataSignatures.unsubscribe(client, channel);
                            }
                        }
                    }

                    out.write((":" + delivered + "\r\n")
                            .getBytes(StandardCharsets.UTF_8));
                    break;
                }

                // SORTED SETS

                case "ZADD": {
                    if (args.size() < 4)
                        throw new IllegalArgumentException("Wrong number of arguments");

                    String key = args.get(1);
                    double score = Double.parseDouble(args.get(2));
                    String member = args.get(3);

                    if (!Double.isFinite(score))
                        throw new IllegalArgumentException("Invalid sorted-set score");

                    SortedSetEntries sortedSet = DataSignatures.sortedSets.computeIfAbsent(
                            key, k -> new SortedSetEntries()
                    );

                    int added;
                    boolean changed;

                    synchronized (DataSignatures.keyVersions) {
                        Double oldScore = sortedSet.getScore(member);

                        added = sortedSet.add(score, member);

                        changed = oldScore == null ||
                                Double.compare(oldScore, score) != 0;

                        if (changed)
                            DataSignatures.markModified(key);
                    }

                    if (changed) {
                        AOFWriter.append(args);

                        if (!ServerConfig.isReplica && !PersistenceConfig.isReplaying())
                            ReplicationManager.propagateCommand(args);
                    }

                    out.write((":" + added + "\r\n")
                            .getBytes(StandardCharsets.UTF_8));
                    break;
                }

                case "ZRANK": {
                    if (args.size() < 3)
                        throw new IllegalArgumentException("Wrong number of arguments");

                    SortedSetEntries sortedSet = DataSignatures.sortedSets.get(args.get(1));

                    Integer rank = sortedSet == null
                            ? null
                            : sortedSet.rank(args.get(2));

                    if (rank == null)
                        out.write("$-1\r\n".getBytes(StandardCharsets.UTF_8));
                    else
                        out.write((":" + rank + "\r\n")
                                .getBytes(StandardCharsets.UTF_8));

                    break;
                }

                case "ZRANGE": {
                    if (args.size() < 4)
                        throw new IllegalArgumentException("Wrong number of arguments");

                    SortedSetEntries sortedSet = DataSignatures.sortedSets.get(args.get(1));

                    List<String> result = sortedSet == null
                            ? List.of()
                            : sortedSet.range(
                            Integer.parseInt(args.get(2)),
                            Integer.parseInt(args.get(3))
                    );

                    StringBuilder response = new StringBuilder("*")
                            .append(result.size()).append("\r\n");

                    for (String value : result) {
                        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);

                        response.append("$").append(bytes.length).append("\r\n")
                                .append(value).append("\r\n");
                    }

                    out.write(response.toString().getBytes(StandardCharsets.UTF_8));
                    break;
                }

                case "ZCARD": {
                    if (args.size() < 2)
                        throw new IllegalArgumentException("Wrong number of arguments");

                    SortedSetEntries sortedSet = DataSignatures.sortedSets.get(args.get(1));

                    out.write((":" + (sortedSet == null ? 0 : sortedSet.size()) + "\r\n")
                            .getBytes(StandardCharsets.UTF_8));
                    break;
                }

                case "ZSCORE": {
                    if (args.size() < 3)
                        throw new IllegalArgumentException("Wrong number of arguments");

                    SortedSetEntries sortedSet = DataSignatures.sortedSets.get(args.get(1));

                    Double score = sortedSet == null
                            ? null
                            : sortedSet.getScore(args.get(2));

                    if (score == null) {
                        out.write("$-1\r\n".getBytes(StandardCharsets.UTF_8));
                    } else {
                        String value = String.valueOf(score);
                        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);

                        out.write(("$" + bytes.length + "\r\n")
                                .getBytes(StandardCharsets.UTF_8));
                        out.write(bytes);
                        out.write("\r\n".getBytes(StandardCharsets.UTF_8));
                    }
                    break;
                }

                case "ZREM": {
                    if (args.size() < 3)
                        throw new IllegalArgumentException("Wrong number of arguments");

                    String key = args.get(1);
                    SortedSetEntries sortedSet = DataSignatures.sortedSets.get(key);

                    int removed = 0;

                    if (sortedSet != null) {
                        synchronized (DataSignatures.keyVersions) {
                            for (int i = 2; i < args.size(); i++) {
                                if (sortedSet.remove(args.get(i)))
                                    removed++;
                            }

                            if (removed > 0)
                                DataSignatures.markModified(key);
                        }
                    }

                    if (removed > 0) {
                        AOFWriter.append(args);

                        if (!ServerConfig.isReplica && !PersistenceConfig.isReplaying())
                            ReplicationManager.propagateCommand(args);
                    }

                    out.write((":" + removed + "\r\n")
                            .getBytes(StandardCharsets.UTF_8));
                    break;
                }

                // BIT COMMANDS

                case "SETBIT": {
                    if (args.size() < 4)
                        throw new IllegalArgumentException("Wrong number of arguments");

                    String key = args.get(1);
                    long offset = Long.parseLong(args.get(2));
                    int value = Integer.parseInt(args.get(3));

                    if (offset < 0 || value < 0 || value > 1)
                        throw new IllegalArgumentException("Invalid bit offset or value");

                    if (offset >= 512L * 1024 * 1024 * 8)
                        throw new IllegalArgumentException("Bit offset out of range");

                    int byteIndex = (int) (offset / 8);
                    int bitIndex = 7 - (int) (offset % 8);
                    int oldBit;

                    synchronized (DataSignatures.keyVersions) {
                        String current = DataSignatures.cache.getOrDefault(key, "");
                        byte[] data = current.getBytes(StandardCharsets.ISO_8859_1);

                        if (data.length <= byteIndex)
                            data = Arrays.copyOf(data, byteIndex + 1);

                        int mask = 1 << bitIndex;

                        oldBit = (data[byteIndex] & mask) == 0 ? 0 : 1;

                        if (value == 1)
                            data[byteIndex] = (byte) (data[byteIndex] | mask);
                        else
                            data[byteIndex] = (byte) (data[byteIndex] & ~mask);

                        DataSignatures.cache.put(
                                key,
                                new String(data, StandardCharsets.ISO_8859_1)
                        );

                        DataSignatures.markModified(key);
                    }

                    AOFWriter.append(args);

                    if (!ServerConfig.isReplica && !PersistenceConfig.isReplaying())
                        ReplicationManager.propagateCommand(args);

                    out.write((":" + oldBit + "\r\n")
                            .getBytes(StandardCharsets.UTF_8));
                    break;
                }

                case "GETBIT": {
                    if (args.size() < 3)
                        throw new IllegalArgumentException("Wrong number of arguments");

                    String key = args.get(1);
                    long offset = Long.parseLong(args.get(2));

                    if (offset < 0)
                        throw new IllegalArgumentException("Invalid bit offset");

                    String current = DataSignatures.cache.get(key);

                    if (current == null || offset >= (long) current.length() * 8) {
                        out.write(":0\r\n".getBytes(StandardCharsets.UTF_8));
                        break;
                    }

                    byte[] data = current.getBytes(StandardCharsets.ISO_8859_1);

                    int byteIndex = (int) (offset / 8);
                    int bitIndex = 7 - (int) (offset % 8);

                    int bit = (data[byteIndex] & (1 << bitIndex)) == 0 ? 0 : 1;

                    out.write((":" + bit + "\r\n")
                            .getBytes(StandardCharsets.UTF_8));
                    break;
                }

                case "STRLEN": {
                    if (args.size() < 2)
                        throw new IllegalArgumentException("Wrong number of arguments");

                    String value = DataSignatures.cache.get(args.get(1));

                    out.write((":" + (value == null ? 0 :
                            value.getBytes(StandardCharsets.ISO_8859_1).length)
                            + "\r\n").getBytes(StandardCharsets.UTF_8));
                    break;
                }

                case "BITCOUNT": {
                    if (args.size() != 2 && args.size() != 4)
                        throw new IllegalArgumentException("Invalid BITCOUNT arguments");

                    String value = DataSignatures.cache.get(args.get(1));

                    if (value == null) {
                        out.write(":0\r\n".getBytes(StandardCharsets.UTF_8));
                        break;
                    }

                    byte[] data = value.getBytes(StandardCharsets.ISO_8859_1);

                    int start = 0;
                    int end = data.length - 1;

                    if (args.size() == 4) {
                        start = Integer.parseInt(args.get(2));
                        end = Integer.parseInt(args.get(3));

                        if (start < 0) start = data.length + start;
                        if (end < 0) end = data.length + end;

                        start = Math.max(start, 0);
                        end = Math.min(end, data.length - 1);
                    }

                    long count = 0;

                    for (int i = start; i <= end && i < data.length; i++) {
                        if (i >= 0)
                            count += Integer.bitCount(data[i] & 0xFF);
                    }

                    out.write((":" + count + "\r\n")
                            .getBytes(StandardCharsets.UTF_8));
                    break;
                }

                case "BITOP": {
                    if (args.size() < 4)
                        throw new IllegalArgumentException("Wrong number of arguments");

                    String operation = args.get(1).toUpperCase(Locale.ROOT);
                    String destination = args.get(2);

                    if (!operation.equals("AND") && !operation.equals("OR"))
                        throw new IllegalArgumentException("BITOP supports AND and OR");

                    List<byte[]> sources = new ArrayList<>();
                    int maxLength = 0;

                    for (int i = 3; i < args.size(); i++) {
                        String value = DataSignatures.cache.get(args.get(i));

                        byte[] bytes = value == null
                                ? new byte[0]
                                : value.getBytes(StandardCharsets.ISO_8859_1);

                        sources.add(bytes);
                        maxLength = Math.max(maxLength, bytes.length);
                    }

                    byte[] result = new byte[maxLength];

                    for (int i = 0; i < maxLength; i++) {
                        int value = operation.equals("AND") ? 255 : 0;

                        for (byte[] source : sources) {
                            int current = i < source.length
                                    ? source[i] & 0xFF
                                    : 0;

                            if (operation.equals("AND"))
                                value &= current;
                            else
                                value |= current;
                        }

                        result[i] = (byte) value;
                    }

                    synchronized (DataSignatures.keyVersions) {
                        DataSignatures.cache.put(
                                destination,
                                new String(result, StandardCharsets.ISO_8859_1)
                        );

                        DataSignatures.markModified(destination);
                    }

                    AOFWriter.append(args);

                    if (!ServerConfig.isReplica && !PersistenceConfig.isReplaying())
                        ReplicationManager.propagateCommand(args);

                    out.write((":" + result.length + "\r\n")
                            .getBytes(StandardCharsets.UTF_8));
                    break;
                }

                // GEO COMMANDS

                case "GEOADD": {
                    if (args.size() < 5 || (args.size() - 2) % 3 != 0)
                        throw new IllegalArgumentException("Invalid GEOADD arguments");

                    String key = args.get(1);

                    // Validate everything before modifying the sorted set.
                    for (int i = 2; i < args.size(); i += 3) {
                        double longitude = Double.parseDouble(args.get(i));
                        double latitude = Double.parseDouble(args.get(i + 1));

                        if (!Double.isFinite(longitude) || !Double.isFinite(latitude) ||
                                longitude < MIN_LON || longitude > MAX_LON ||
                                latitude < MIN_LAT || latitude > MAX_LAT)
                            throw new IllegalArgumentException("Invalid longitude,latitude pair");
                    }

                    SortedSetEntries sortedSet = DataSignatures.sortedSets.computeIfAbsent(
                            key, k -> new SortedSetEntries()
                    );

                    int added = 0;
                    boolean changed = false;

                    synchronized (DataSignatures.keyVersions) {
                        synchronized (sortedSet) {
                            for (int i = 2; i < args.size(); i += 3) {
                                double longitude = Double.parseDouble(args.get(i));
                                double latitude = Double.parseDouble(args.get(i + 1));
                                String member = args.get(i + 2);

                                double minLon = MIN_LON, maxLon = MAX_LON;
                                double minLat = MIN_LAT, maxLat = MAX_LAT;

                                long hash = 0;

                                for (int j = 0; j < GEOHASH_STEP; j++) {
                                    double midLon = (minLon + maxLon) / 2.0;

                                    hash <<= 1;

                                    if (longitude >= midLon) {
                                        hash |= 1;
                                        minLon = midLon;
                                    } else {
                                        maxLon = midLon;
                                    }

                                    double midLat = (minLat + maxLat) / 2.0;

                                    hash <<= 1;

                                    if (latitude >= midLat) {
                                        hash |= 1;
                                        minLat = midLat;
                                    } else {
                                        maxLat = midLat;
                                    }
                                }

                                double score = (double) hash;

                                // Coordinates represented by the geohash cell.
                                double storedLongitude = (minLon + maxLon) / 2.0;
                                double storedLatitude = (minLat + maxLat) / 2.0;

                                SetEntry previous = sortedSet.getEntry(member);

                                if (previous == null ||
                                        Double.compare(previous.score(), score) != 0)
                                    changed = true;

                                added += sortedSet.addGeo(
                                        score,
                                        member,
                                        storedLongitude,
                                        storedLatitude
                                );
                            }

                            if (changed)
                                DataSignatures.markModified(key);
                        }
                    }

                    if (changed) {
                        AOFWriter.append(args);

                        if (!ServerConfig.isReplica && !PersistenceConfig.isReplaying())
                            ReplicationManager.propagateCommand(args);
                    }

                    out.write((":" + added + "\r\n").getBytes(StandardCharsets.UTF_8));
                    break;
                }

                case "GEOPOS": {
                    if (args.size() < 3)
                        throw new IllegalArgumentException("Wrong number of arguments");

                    SortedSetEntries sortedSet = DataSignatures.sortedSets.get(args.get(1));

                    StringBuilder response = new StringBuilder("*")
                            .append(args.size() - 2).append("\r\n");

                    if (sortedSet != null) {
                        synchronized (sortedSet) {
                            for (int i = 2; i < args.size(); i++) {
                                SetEntry entry = sortedSet.getEntry(args.get(i));

                                if (entry == null) {
                                    response.append("*-1\r\n");
                                    continue;
                                }

                                long bits = (long) entry.score();

                                long latIndex = bits & 0x5555555555555555L;
                                latIndex = (latIndex | (latIndex >>> 1)) & 0x3333333333333333L;
                                latIndex = (latIndex | (latIndex >>> 2)) & 0x0F0F0F0F0F0F0F0FL;
                                latIndex = (latIndex | (latIndex >>> 4)) & 0x00FF00FF00FF00FFL;
                                latIndex = (latIndex | (latIndex >>> 8)) & 0x0000FFFF0000FFFFL;
                                latIndex = (latIndex | (latIndex >>> 16)) & 0x00000000FFFFFFFFL;

                                long lonIndex = bits >>> 1;
                                lonIndex &= 0x5555555555555555L;
                                lonIndex = (lonIndex | (lonIndex >>> 1)) & 0x3333333333333333L;
                                lonIndex = (lonIndex | (lonIndex >>> 2)) & 0x0F0F0F0F0F0F0F0FL;
                                lonIndex = (lonIndex | (lonIndex >>> 4)) & 0x00FF00FF00FF00FFL;
                                lonIndex = (lonIndex | (lonIndex >>> 8)) & 0x0000FFFF0000FFFFL;
                                lonIndex = (lonIndex | (lonIndex >>> 16)) & 0x00000000FFFFFFFFL;

                                double latitude = MIN_LAT
                                        + ((latIndex + 0.5) / GEOHASH_SCALE)
                                        * (MAX_LAT - MIN_LAT);

                                double longitude = MIN_LON
                                        + ((lonIndex + 0.5) / GEOHASH_SCALE)
                                        * (MAX_LON - MIN_LON);

                                String lon = String.valueOf(longitude);
                                String lat = String.valueOf(latitude);

                                byte[] lonBytes = lon.getBytes(StandardCharsets.UTF_8);
                                byte[] latBytes = lat.getBytes(StandardCharsets.UTF_8);

                                response.append("*2\r\n$")
                                        .append(lonBytes.length).append("\r\n")
                                        .append(lon).append("\r\n$")
                                        .append(latBytes.length).append("\r\n")
                                        .append(lat).append("\r\n");
                            }
                        }
                    } else {
                        for (int i = 2; i < args.size(); i++)
                            response.append("*-1\r\n");
                    }

                    out.write(response.toString().getBytes(StandardCharsets.UTF_8));
                    break;
                }

                case "GEODIST": {
                    if (args.size() != 4 && args.size() != 5)
                        throw new IllegalArgumentException("Invalid GEODIST arguments");

                    SortedSetEntries sortedSet = DataSignatures.sortedSets.get(args.get(1));

                    if (sortedSet == null) {
                        out.write("$-1\r\n".getBytes(StandardCharsets.UTF_8));
                        break;
                    }

                    SetEntry first;
                    SetEntry second;

                    synchronized (sortedSet) {
                        first = sortedSet.getEntry(args.get(2));
                        second = sortedSet.getEntry(args.get(3));
                    }

                    if (first == null || second == null) {
                        out.write("$-1\r\n".getBytes(StandardCharsets.UTF_8));
                        break;
                    }

                    long bits1 = (long) first.score();
                    long bits2 = (long) second.score();

                    long latIndex1 = bits1 & 0x5555555555555555L;
                    latIndex1 = (latIndex1 | (latIndex1 >>> 1)) & 0x3333333333333333L;
                    latIndex1 = (latIndex1 | (latIndex1 >>> 2)) & 0x0F0F0F0F0F0F0F0FL;
                    latIndex1 = (latIndex1 | (latIndex1 >>> 4)) & 0x00FF00FF00FF00FFL;
                    latIndex1 = (latIndex1 | (latIndex1 >>> 8)) & 0x0000FFFF0000FFFFL;
                    latIndex1 = (latIndex1 | (latIndex1 >>> 16)) & 0x00000000FFFFFFFFL;

                    long lonIndex1 = bits1 >>> 1;
                    lonIndex1 &= 0x5555555555555555L;
                    lonIndex1 = (lonIndex1 | (lonIndex1 >>> 1)) & 0x3333333333333333L;
                    lonIndex1 = (lonIndex1 | (lonIndex1 >>> 2)) & 0x0F0F0F0F0F0F0F0FL;
                    lonIndex1 = (lonIndex1 | (lonIndex1 >>> 4)) & 0x00FF00FF00FF00FFL;
                    lonIndex1 = (lonIndex1 | (lonIndex1 >>> 8)) & 0x0000FFFF0000FFFFL;
                    lonIndex1 = (lonIndex1 | (lonIndex1 >>> 16)) & 0x00000000FFFFFFFFL;

                    long latIndex2 = bits2 & 0x5555555555555555L;
                    latIndex2 = (latIndex2 | (latIndex2 >>> 1)) & 0x3333333333333333L;
                    latIndex2 = (latIndex2 | (latIndex2 >>> 2)) & 0x0F0F0F0F0F0F0F0FL;
                    latIndex2 = (latIndex2 | (latIndex2 >>> 4)) & 0x00FF00FF00FF00FFL;
                    latIndex2 = (latIndex2 | (latIndex2 >>> 8)) & 0x0000FFFF0000FFFFL;
                    latIndex2 = (latIndex2 | (latIndex2 >>> 16)) & 0x00000000FFFFFFFFL;

                    long lonIndex2 = bits2 >>> 1;
                    lonIndex2 &= 0x5555555555555555L;
                    lonIndex2 = (lonIndex2 | (lonIndex2 >>> 1)) & 0x3333333333333333L;
                    lonIndex2 = (lonIndex2 | (lonIndex2 >>> 2)) & 0x0F0F0F0F0F0F0F0FL;
                    lonIndex2 = (lonIndex2 | (lonIndex2 >>> 4)) & 0x00FF00FF00FF00FFL;
                    lonIndex2 = (lonIndex2 | (lonIndex2 >>> 8)) & 0x0000FFFF0000FFFFL;
                    lonIndex2 = (lonIndex2 | (lonIndex2 >>> 16)) & 0x00000000FFFFFFFFL;

                    double lat1 = MIN_LAT
                            + ((latIndex1 + 0.5) / GEOHASH_SCALE)
                            * (MAX_LAT - MIN_LAT);

                    double lon1 = MIN_LON
                            + ((lonIndex1 + 0.5) / GEOHASH_SCALE)
                            * (MAX_LON - MIN_LON);

                    double lat2 = MIN_LAT
                            + ((latIndex2 + 0.5) / GEOHASH_SCALE)
                            * (MAX_LAT - MIN_LAT);

                    double lon2 = MIN_LON
                            + ((lonIndex2 + 0.5) / GEOHASH_SCALE)
                            * (MAX_LON - MIN_LON);

                    double lon1r = Math.toRadians(lon1);
                    double lon2r = Math.toRadians(lon2);
                    double lat1r = Math.toRadians(lat1);
                    double lat2r = Math.toRadians(lat2);

                    double u = Math.sin((lat2r - lat1r) / 2.0);
                    double v = Math.sin((lon2r - lon1r) / 2.0);

                    double a = u * u
                            + Math.cos(lat1r) * Math.cos(lat2r) * v * v;

                    a = Math.max(0.0, Math.min(1.0, a));

                    double distance = 2.0 * EARTH_RADIUS_IN_METERS
                            * Math.asin(Math.sqrt(a));

                    String unit = args.size() == 5
                            ? args.get(4).toLowerCase(Locale.ROOT)
                            : "m";

                    distance = switch (unit) {
                        case "m" -> distance;
                        case "km" -> distance / 1000.0;
                        case "mi" -> distance / 1609.344;
                        case "ft" -> distance / 0.3048;
                        default -> throw new IllegalArgumentException("Invalid distance unit");
                    };

                    String result = BigDecimal.valueOf(distance).toPlainString();
                    byte[] bytes = result.getBytes(StandardCharsets.UTF_8);

                    out.write(("$" + bytes.length + "\r\n")
                            .getBytes(StandardCharsets.UTF_8));
                    out.write(bytes);
                    out.write("\r\n".getBytes(StandardCharsets.UTF_8));
                    break;
                }

                case "GEOSEARCH": {
                    if (args.size() != 8 ||
                            !args.get(2).equalsIgnoreCase("FROMLONLAT") ||
                            !args.get(5).equalsIgnoreCase("BYRADIUS"))
                        throw new IllegalArgumentException("Invalid GEOSEARCH syntax");

                    String key = args.get(1);

                    double longitude = Double.parseDouble(args.get(3));
                    double latitude = Double.parseDouble(args.get(4));
                    double radius = Double.parseDouble(args.get(6));

                    if (!Double.isFinite(longitude) ||
                            !Double.isFinite(latitude) ||
                            longitude < MIN_LON || longitude > MAX_LON ||
                            latitude < MIN_LAT || latitude > MAX_LAT) {
                        throw new IllegalArgumentException("Invalid longitude,latitude pair");
                    }

                    if (!Double.isFinite(radius) || radius < 0)
                        throw new IllegalArgumentException("Invalid radius");

                    String unit = args.get(7).toLowerCase(Locale.ROOT);

                    radius = switch (unit) {
                        case "m" -> radius;
                        case "km" -> radius * 1000.0;
                        case "mi" -> radius * 1609.344;
                        case "ft" -> radius * 0.3048;
                        default -> throw new IllegalArgumentException("Invalid distance unit");
                    };

                    if (!Double.isFinite(radius))
                        throw new IllegalArgumentException("Radius out of range");

                    SortedSetEntries sortedSet = DataSignatures.sortedSets.get(key);
                    List<String> members = new ArrayList<>();

                    if (sortedSet != null) {
                        synchronized (sortedSet) {
                            for (SetEntry entry : sortedSet.SearchbyScore) {
                                long bits = (long) entry.score();

                                long latIndex = bits & 0x5555555555555555L;
                                latIndex = (latIndex | (latIndex >>> 1)) & 0x3333333333333333L;
                                latIndex = (latIndex | (latIndex >>> 2)) & 0x0F0F0F0F0F0F0F0FL;
                                latIndex = (latIndex | (latIndex >>> 4)) & 0x00FF00FF00FF00FFL;
                                latIndex = (latIndex | (latIndex >>> 8)) & 0x0000FFFF0000FFFFL;
                                latIndex = (latIndex | (latIndex >>> 16)) & 0x00000000FFFFFFFFL;

                                long lonIndex = bits >>> 1;
                                lonIndex &= 0x5555555555555555L;
                                lonIndex = (lonIndex | (lonIndex >>> 1)) & 0x3333333333333333L;
                                lonIndex = (lonIndex | (lonIndex >>> 2)) & 0x0F0F0F0F0F0F0F0FL;
                                lonIndex = (lonIndex | (lonIndex >>> 4)) & 0x00FF00FF00FF00FFL;
                                lonIndex = (lonIndex | (lonIndex >>> 8)) & 0x0000FFFF0000FFFFL;
                                lonIndex = (lonIndex | (lonIndex >>> 16)) & 0x00000000FFFFFFFFL;

                                double pointLat = MIN_LAT
                                        + ((latIndex + 0.5) / GEOHASH_SCALE)
                                        * (MAX_LAT - MIN_LAT);

                                double pointLon = MIN_LON
                                        + ((lonIndex + 0.5) / GEOHASH_SCALE)
                                        * (MAX_LON - MIN_LON);

                                double lon1r = Math.toRadians(longitude);
                                double lon2r = Math.toRadians(pointLon);
                                double lat1r = Math.toRadians(latitude);
                                double lat2r = Math.toRadians(pointLat);

                                double u = Math.sin((lat2r - lat1r) / 2.0);
                                double v = Math.sin((lon2r - lon1r) / 2.0);

                                double a = u * u
                                        + Math.cos(lat1r) * Math.cos(lat2r) * v * v;

                                a = Math.max(0.0, Math.min(1.0, a));

                                double distance = 2.0 * EARTH_RADIUS_IN_METERS
                                        * Math.asin(Math.sqrt(a));

                                if (distance <= radius)
                                    members.add(entry.member());
                            }
                        }
                    }

                    StringBuilder response = new StringBuilder("*")
                            .append(members.size()).append("\r\n");

                    for (String member : members) {
                        byte[] bytes = member.getBytes(StandardCharsets.UTF_8);

                        response.append("$").append(bytes.length).append("\r\n")
                                .append(member).append("\r\n");
                    }

                    out.write(response.toString().getBytes(StandardCharsets.UTF_8));
                    break;
                }

                // ACL

                case "ACL": {
                    if (args.size() < 2)
                        throw new IllegalArgumentException("Wrong number of arguments");

                    String subcommand = args.get(1).toUpperCase(Locale.ROOT);

                    switch (subcommand) {

                        case "WHOAMI": {
                            if (connection == null || !connection.isAuthenticated()) {
                                out.write("-NOAUTH Authentication required.\r\n"
                                        .getBytes(StandardCharsets.UTF_8));
                                break;
                            }

                            String username = connection.getAuthenticatedUser();
                            byte[] bytes = username.getBytes(StandardCharsets.UTF_8);

                            out.write(("$" + bytes.length + "\r\n")
                                    .getBytes(StandardCharsets.UTF_8));
                            out.write(bytes);
                            out.write("\r\n".getBytes(StandardCharsets.UTF_8));
                            break;
                        }

                        case "SETUSER": {
                            if (args.size() < 3)
                                throw new IllegalArgumentException("Wrong number of arguments");

                            String username = args.get(2);

                            ACLUser user = DataSignatures.users.computeIfAbsent(
                                    username, k -> new ACLUser()
                            );

                            synchronized (user) {
                                for (int i = 3; i < args.size(); i++) {
                                    String rule = args.get(i);

                                    if (rule.startsWith(">")) {
                                        String password = rule.substring(1);

                                        MessageDigest digest =
                                                MessageDigest.getInstance("SHA-256");

                                        byte[] hash = digest.digest(
                                                password.getBytes(StandardCharsets.UTF_8)
                                        );

                                        StringBuilder hashedPassword = new StringBuilder();

                                        for (byte b : hash)
                                            hashedPassword.append(
                                                    String.format("%02x", b & 0xff)
                                            );

                                        user.passwords.add(hashedPassword.toString());
                                        user.nopass = false;

                                    } else if (rule.equals("nopass")) {
                                        user.nopass = true;
                                        user.passwords.clear();

                                    } else if (rule.equals("resetpass")) {
                                        user.nopass = false;
                                        user.passwords.clear();
                                    }
                                }
                            }

                            out.write("+OK\r\n".getBytes(StandardCharsets.UTF_8));
                            break;
                        }

                        case "GETUSER": {
                            if (args.size() < 3)
                                throw new IllegalArgumentException("Wrong number of arguments");

                            ACLUser user = DataSignatures.users.get(args.get(2));

                            if (user == null) {
                                out.write("$-1\r\n".getBytes(StandardCharsets.UTF_8));
                                break;
                            }

                            StringBuilder response = new StringBuilder("*4\r\n")
                                    .append("$5\r\nflags\r\n");

                            synchronized (user) {
                                List<String> flags = new ArrayList<>();

                                if (user.nopass)
                                    flags.add("nopass");

                                response.append("*").append(flags.size()).append("\r\n");

                                for (String flag : flags) {
                                    byte[] bytes = flag.getBytes(StandardCharsets.UTF_8);

                                    response.append("$").append(bytes.length).append("\r\n")
                                            .append(flag).append("\r\n");
                                }

                                response.append("$9\r\npasswords\r\n")
                                        .append("*").append(user.passwords.size()).append("\r\n");

                                for (String password : user.passwords) {
                                    byte[] bytes = password.getBytes(StandardCharsets.UTF_8);

                                    response.append("$").append(bytes.length).append("\r\n")
                                            .append(password).append("\r\n");
                                }
                            }

                            out.write(response.toString().getBytes(StandardCharsets.UTF_8));
                            break;
                        }

                        default:
                            out.write("-ERR Unknown ACL subcommand\r\n"
                                    .getBytes(StandardCharsets.UTF_8));
                    }
                    break;
                }

                case "AUTH": {
                    if (args.size() != 3)
                        throw new IllegalArgumentException("Wrong number of arguments for AUTH");

                    if (connection == null) {
                        out.write("-ERR Authentication is unavailable in this context\r\n"
                                .getBytes(StandardCharsets.UTF_8));
                        break;
                    }

                    String username = args.get(1);
                    String password = args.get(2);

                    ACLUser user = DataSignatures.users.get(username);

                    if (user == null) {
                        out.write("-WRONGPASS invalid username-password pair\r\n"
                                .getBytes(StandardCharsets.UTF_8));
                        break;
                    }

                    MessageDigest digest = MessageDigest.getInstance("SHA-256");

                    byte[] hash = digest.digest(
                            password.getBytes(StandardCharsets.UTF_8)
                    );

                    StringBuilder hashedPassword = new StringBuilder();

                    for (byte b : hash)
                        hashedPassword.append(String.format("%02x", b & 0xff));

                    boolean valid;

                    synchronized (user) {
                        valid = user.passwords.contains(hashedPassword.toString());
                    }

                    if (!valid) {
                        out.write("-WRONGPASS invalid username-password pair\r\n"
                                .getBytes(StandardCharsets.UTF_8));
                        break;
                    }

                    connection.setAuthenticatedUser(username);
                    out.write("+OK\r\n".getBytes(StandardCharsets.UTF_8));
                    break;
                }

                default: {
                    out.write(("-ERR unknown command '"
                            + command.toLowerCase(Locale.ROOT) + "'\r\n")
                            .getBytes(StandardCharsets.UTF_8));
                    break;
                }
            }

        } catch (IllegalArgumentException | IndexOutOfBoundsException |
                 ArithmeticException e) {

            String message = e.getMessage() == null
                    ? "Invalid command arguments"
                    : e.getMessage();

            message = message.replace("\r", " ").replace("\n", " ");

            out.write(("-ERR " + message + "\r\n")
                    .getBytes(StandardCharsets.UTF_8));
        }

        out.flush();
    }
}