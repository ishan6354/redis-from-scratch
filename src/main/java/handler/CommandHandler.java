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

    private static void handleExec(
            OutputStream outputStream,
            boolean[] inTransaction,
            List<List<String>> transactionQueue,
            Map<String, Long> watchedKeys,
            ConnectionThread connection
    ) throws IOException, InterruptedException, NoSuchAlgorithmException {

        if (!inTransaction[0]) {
            writeError(outputStream, "EXEC without MULTI");
            return;
        }

        boolean modified = false;

        synchronized (DataSignatures.keyVersions) {
            for (Map.Entry<String, Long> entry : watchedKeys.entrySet()) {
                long currentVersion = DataSignatures.keyVersions
                        .getOrDefault(entry.getKey(), 0L);

                if (currentVersion != entry.getValue()) {
                    modified = true;
                    break;
                }
            }
        }

        if (modified) {
            outputStream.write("*-1\r\n".getBytes(StandardCharsets.UTF_8));
        } else {
            ByteArrayOutputStream temp = new ByteArrayOutputStream();

            List<List<String>> commands = new ArrayList<>(transactionQueue);

            for (List<String> cmd : commands) {
                handle(
                        cmd,
                        temp,
                        new boolean[]{false},
                        new ArrayList<>(),
                        watchedKeys,
                        connection
                );
            }

            outputStream.write(
                    ("*" + commands.size() + "\r\n").getBytes(StandardCharsets.UTF_8)
            );

            outputStream.write(temp.toByteArray());
        }

        transactionQueue.clear();
        watchedKeys.clear();
        inTransaction[0] = false;
    }

    public static void handle(
            List<String> args,
            OutputStream outputStream,
            boolean[] inTransaction,
            List<List<String>> transactionQueue,
            Map<String, Long> watchedKeys,
            ConnectionThread connection
    ) throws IOException, InterruptedException, NoSuchAlgorithmException {

        if (args == null || args.isEmpty())
            throw new IOException("Empty command");

        if (outputStream == null)
            throw new IOException("OutputStream cannot be null");

        if (inTransaction == null || transactionQueue == null || watchedKeys == null)
            throw new IOException("Invalid transaction state");

        String command = args.get(0).toUpperCase(Locale.ROOT);

        // Pub/Sub subscribed mode
        if (DataSignatures.clientSubscriptions.containsKey(outputStream)) {
            Set<String> allowed = Set.of("SUBSCRIBE", "UNSUBSCRIBE", "PING");

            if (!allowed.contains(command)) {
                writeError(outputStream,
                        "Can't execute '" + command.toLowerCase(Locale.ROOT)
                                + "' in subscribed mode");
                return;
            }
        }

        // Transaction command queuing
        if (inTransaction[0] &&
                !Set.of("EXEC", "DISCARD", "MULTI", "WATCH", "UNWATCH").contains(command)) {

            transactionQueue.add(new ArrayList<>(args));
            writeSimple(outputStream, "QUEUED");
            outputStream.flush();
            return;
        }

        try {
            switch (command) {

                // -----------------------------------------
                // BASIC COMMANDS
                // -----------------------------------------

                case "PING": {
                    if (DataSignatures.clientSubscriptions.containsKey(outputStream)) {
                        writeArrayBulk(outputStream,
                                List.of("pong", args.size() > 1 ? args.get(1) : ""));
                    } else if (args.size() == 1) {
                        writeSimple(outputStream, "PONG");
                    } else {
                        requireArgs(args, 2);
                        writeBulk(outputStream, args.get(1));
                    }
                    break;
                }

                case "ECHO": {
                    requireArgs(args, 2);
                    writeBulk(outputStream, args.get(1));
                    break;
                }

                case "QUIT": {
                    writeSimple(outputStream, "OK");
                    break;
                }

                case "REPLCONF": {
                    requireArgs(args, 2);

                    if (args.get(1).equalsIgnoreCase("ACK")) {
                        requireArgs(args, 3);
                        ReplicationManager.acknowledge(
                                outputStream,
                                Long.parseLong(args.get(2))
                        );
                    } else {
                        writeSimple(outputStream, "OK");
                    }
                    break;
                }

                case "PSYNC": {
                    sendFullResync(outputStream);
                    break;
                }

                // -----------------------------------------
                // STRING COMMANDS
                // -----------------------------------------

                case "SET": {
                    handleSet(args, outputStream);
                    break;
                }

                case "GET": {
                    requireArgs(args, 2);
                    writeBulk(outputStream, DataSignatures.cache.get(args.get(1)));
                    break;
                }

                case "INCR": {
                    requireArgs(args, 2);

                    String key = args.get(1);
                    long value;

                    synchronized (DataSignatures.keyVersions) {
                        String current = DataSignatures.cache.get(key);

                        try {
                            value = current == null
                                    ? 1L
                                    : Math.addExact(Long.parseLong(current), 1L);

                        } catch (NumberFormatException | ArithmeticException e) {
                            writeError(outputStream,
                                    "value is not an integer or out of range");
                            break;
                        }

                        DataSignatures.cache.put(key, String.valueOf(value));
                        DataSignatures.markModified(key);
                    }

                    persistAndPropagate(args);
                    writeInteger(outputStream, value);
                    break;
                }

                // -----------------------------------------
                // LIST COMMANDS
                // -----------------------------------------

                case "RPUSH":
                case "LPUSH": {
                    requireArgs(args, 3);

                    String key = args.get(1);

                    List<String> list =
                            DataSignatures.listKeys.computeIfAbsent(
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

                    persistAndPropagate(args);
                    writeInteger(outputStream, size);
                    break;
                }

                case "LLEN": {
                    requireArgs(args, 2);

                    List<String> list = DataSignatures.listKeys.get(args.get(1));
                    int size = 0;

                    if (list != null) {
                        synchronized (list) {
                            size = list.size();
                        }
                    }

                    writeInteger(outputStream, size);
                    break;
                }

                case "LRANGE": {
                    requireArgs(args, 4);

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
                                if (i >= 0) result.add(list.get(i));
                            }
                        }
                    }

                    writeArrayBulk(outputStream, result);
                    break;
                }

                case "LPOP": {
                    handleLPop(args, outputStream);
                    break;
                }

                case "BLPOP": {
                    handleBLPop(args, outputStream);
                    break;
                }

                // -----------------------------------------
                // TYPE
                // -----------------------------------------

                case "TYPE": {
                    requireArgs(args, 2);

                    String key = args.get(1);

                    String type =
                            DataSignatures.cache.containsKey(key) ? "string" :
                                    DataSignatures.listKeys.containsKey(key) ? "list" :
                                            DataSignatures.streams.containsKey(key) ? "stream" :
                                                    DataSignatures.sortedSets.containsKey(key) ? "zset" :
                                                            "none";

                    writeSimple(outputStream, type);
                    break;
                }

                // -----------------------------------------
                // STREAM COMMANDS
                // -----------------------------------------

                case "XADD": {
                    handleXAdd(args, outputStream);
                    break;
                }

                case "XRANGE": {
                    handleXRange(args, outputStream);
                    break;
                }

                case "XREAD": {
                    handleXRead(args, outputStream);
                    break;
                }

                // -----------------------------------------
                // TRANSACTIONS
                // -----------------------------------------

                case "MULTI": {
                    if (inTransaction[0]) {
                        writeError(outputStream, "MULTI calls cannot be nested");
                        break;
                    }

                    inTransaction[0] = true;
                    transactionQueue.clear();

                    writeSimple(outputStream, "OK");
                    break;
                }

                case "EXEC": {
                    handleExec(
                            outputStream,
                            inTransaction,
                            transactionQueue,
                            watchedKeys,
                            connection
                    );
                    break;
                }

                case "DISCARD": {
                    if (!inTransaction[0]) {
                        writeError(outputStream, "DISCARD without MULTI");
                        break;
                    }

                    transactionQueue.clear();
                    watchedKeys.clear();
                    inTransaction[0] = false;

                    writeSimple(outputStream, "OK");
                    break;
                }

                case "WATCH": {
                    if (inTransaction[0]) {
                        writeError(outputStream, "WATCH inside MULTI is not allowed");
                        break;
                    }

                    requireArgs(args, 2);

                    synchronized (DataSignatures.keyVersions) {
                        for (int i = 1; i < args.size(); i++) {
                            String key = args.get(i);

                            watchedKeys.put(
                                    key,
                                    DataSignatures.keyVersions.getOrDefault(key, 0L)
                            );
                        }
                    }

                    writeSimple(outputStream, "OK");
                    break;
                }

                case "UNWATCH": {
                    watchedKeys.clear();
                    writeSimple(outputStream, "OK");
                    break;
                }

                // -----------------------------------------
                // REPLICATION
                // -----------------------------------------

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

                    writeBulk(outputStream, info);
                    break;
                }

                case "WAIT": {
                    requireArgs(args, 3);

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

                    writeInteger(outputStream, count);
                    break;
                }

                // -----------------------------------------
                // CONFIG
                // -----------------------------------------

                case "CONFIG": {
                    requireArgs(args, 3);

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
                        outputStream.write("*0\r\n".getBytes(StandardCharsets.UTF_8));
                    } else {
                        writeArrayBulk(outputStream, List.of(key, value));
                    }

                    break;
                }

                // -----------------------------------------
                // KEYS
                // -----------------------------------------

                case "KEYS": {
                    requireArgs(args, 2);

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

                    writeArrayBulk(outputStream, matches);
                    break;
                }

                // -----------------------------------------
                // PUB/SUB
                // -----------------------------------------

                case "SUBSCRIBE": {
                    requireArgs(args, 2);

                    for (int i = 1; i < args.size(); i++) {
                        String channel = args.get(i);

                        DataSignatures.subscribe(outputStream, channel);

                        int count = DataSignatures.clientSubscriptions
                                .get(outputStream).size();

                        writePubSubResponse(
                                outputStream, "subscribe", channel, count
                        );
                    }

                    break;
                }

                case "UNSUBSCRIBE": {
                    Set<String> channels = DataSignatures.clientSubscriptions
                            .getOrDefault(outputStream, Set.of());

                    List<String> targets = args.size() > 1
                            ? args.subList(1, args.size())
                            : new ArrayList<>(channels);

                    if (targets.isEmpty()) {
                        writePubSubResponse(outputStream, "unsubscribe", null, 0);
                        break;
                    }

                    for (String channel : targets) {
                        DataSignatures.unsubscribe(outputStream, channel);

                        int count = DataSignatures.clientSubscriptions
                                .getOrDefault(outputStream, Set.of()).size();

                        writePubSubResponse(
                                outputStream, "unsubscribe", channel, count
                        );
                    }

                    break;
                }

                case "PUBLISH": {
                    requireArgs(args, 3);

                    String channel = args.get(1);
                    String message = args.get(2);

                    Set<OutputStream> clients =
                            DataSignatures.subscriptions.get(channel);

                    int delivered = 0;

                    if (clients != null) {
                        byte[] response = encodeArray(
                                List.of("message", channel, message)
                        );

                        for (OutputStream client : clients) {
                            try {
                                synchronized (client) {
                                    client.write(response);
                                    client.flush();
                                }

                                delivered++;

                            } catch (IOException e) {
                                DataSignatures.unsubscribe(client, channel);
                            }
                        }
                    }

                    writeInteger(outputStream, delivered);
                    break;
                }

                // -----------------------------------------
                // SORTED SETS
                // -----------------------------------------

                case "ZADD": {
                    requireArgs(args, 4);

                    String key = args.get(1);
                    double score = Double.parseDouble(args.get(2));
                    String member = args.get(3);

                    if (Double.isNaN(score))
                        throw new IllegalArgumentException("Invalid sorted-set score");

                    SortedSetEntries sortedSet =
                            DataSignatures.sortedSets.computeIfAbsent(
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

                    if (changed)
                        persistAndPropagate(args);

                    writeInteger(outputStream, added);
                    break;
                }

                case "ZRANK": {
                    requireArgs(args, 3);

                    SortedSetEntries sortedSet =
                            DataSignatures.sortedSets.get(args.get(1));

                    Integer rank = sortedSet == null
                            ? null
                            : sortedSet.rank(args.get(2));

                    if (rank == null)
                        writeNullBulk(outputStream);
                    else
                        writeInteger(outputStream, rank);

                    break;
                }

                case "ZRANGE": {
                    requireArgs(args, 4);

                    SortedSetEntries sortedSet =
                            DataSignatures.sortedSets.get(args.get(1));

                    List<String> result = sortedSet == null
                            ? List.of()
                            : sortedSet.range(
                            Integer.parseInt(args.get(2)),
                            Integer.parseInt(args.get(3))
                    );

                    writeArrayBulk(outputStream, result);
                    break;
                }

                case "ZCARD": {
                    requireArgs(args, 2);

                    SortedSetEntries sortedSet =
                            DataSignatures.sortedSets.get(args.get(1));

                    writeInteger(
                            outputStream,
                            sortedSet == null ? 0 : sortedSet.size()
                    );

                    break;
                }

                case "ZSCORE": {
                    requireArgs(args, 3);

                    SortedSetEntries sortedSet =
                            DataSignatures.sortedSets.get(args.get(1));

                    Double score = sortedSet == null
                            ? null
                            : sortedSet.getScore(args.get(2));

                    writeBulk(
                            outputStream,
                            score == null ? null : String.valueOf(score)
                    );

                    break;
                }

                case "ZREM": {
                    requireArgs(args, 3);

                    String key = args.get(1);

                    SortedSetEntries sortedSet =
                            DataSignatures.sortedSets.get(key);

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

                    if (removed > 0)
                        persistAndPropagate(args);

                    writeInteger(outputStream, removed);
                    break;
                }

                // -----------------------------------------
                // BIT COMMANDS
                // -----------------------------------------

                case "SETBIT": {
                    handleSetBit(args, outputStream);
                    break;
                }

                case "GETBIT": {
                    handleGetBit(args, outputStream);
                    break;
                }

                case "STRLEN": {
                    requireArgs(args, 2);

                    String value = DataSignatures.cache.get(args.get(1));

                    writeInteger(
                            outputStream,
                            value == null ? 0 :
                                    value.getBytes(StandardCharsets.ISO_8859_1).length
                    );

                    break;
                }

                case "BITCOUNT": {
                    handleBitCount(args, outputStream);
                    break;
                }

                case "BITOP": {
                    handleBitOp(args, outputStream);
                    break;
                }

                // -----------------------------------------
                // GEO COMMANDS
                // -----------------------------------------

                case "GEOADD": {
                    handleGeoAdd(args, outputStream);
                    break;
                }

                case "GEOPOS": {
                    handleGeoPos(args, outputStream);
                    break;
                }

                case "GEODIST": {
                    handleGeoDist(args, outputStream);
                    break;
                }

                case "GEOSEARCH": {
                    handleGeoSearch(args, outputStream);
                    break;
                }

                // -----------------------------------------
                // ACL
                // -----------------------------------------

                case "ACL": {
                    handleAcl(args, outputStream, connection);
                    break;
                }

                case "AUTH": {
                    handleAuth(args, outputStream, connection);
                    break;
                }

                default: {
                    writeError(
                            outputStream,
                            "unknown command '" + command.toLowerCase(Locale.ROOT) + "'"
                    );
                    break;
                }
            }

        } catch (IllegalArgumentException | IndexOutOfBoundsException |
                 ArithmeticException e) {

            writeError(
                    outputStream,
                    e.getMessage() == null
                            ? "Invalid command arguments"
                            : e.getMessage()
            );
        }

        outputStream.flush();
    }

    // =========================================================
    // COMMON HELPERS
    // =========================================================

    private static void requireArgs(List<String> args, int minimum) {
        if (args.size() < minimum)
            throw new IllegalArgumentException("Wrong number of arguments");
    }

    private static void persistAndPropagate(List<String> args) throws IOException {
        AOFWriter.append(args);

        if (!ServerConfig.isReplica && !PersistenceConfig.isReplaying())
            ReplicationManager.propagateCommand(args);
    }

    private static void writeSimple(OutputStream out, String value) throws IOException {
        out.write(("+" + value + "\r\n").getBytes(StandardCharsets.UTF_8));
    }

    private static void writeError(OutputStream out, String value) throws IOException {
        String safe = value.replace("\r", " ").replace("\n", " ");

        out.write(
                ("-ERR " + safe + "\r\n").getBytes(StandardCharsets.UTF_8)
        );
    }

    private static void writeInteger(OutputStream out, long value) throws IOException {
        out.write((":" + value + "\r\n").getBytes(StandardCharsets.UTF_8));
    }

    private static void writeNullBulk(OutputStream out) throws IOException {
        out.write("$-1\r\n".getBytes(StandardCharsets.UTF_8));
    }

    private static void writeBulk(OutputStream out, String value) throws IOException {
        if (value == null) {
            writeNullBulk(out);
            return;
        }

        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);

        out.write(
                ("$" + bytes.length + "\r\n").getBytes(StandardCharsets.UTF_8)
        );

        out.write(bytes);
        out.write("\r\n".getBytes(StandardCharsets.UTF_8));
    }

    private static void appendBulk(StringBuilder builder, String value) {
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);

        builder.append("$").append(bytes.length).append("\r\n")
                .append(value).append("\r\n");
    }

    private static void writeArrayBulk(OutputStream out, List<String> values)
            throws IOException {

        StringBuilder response = new StringBuilder("*")
                .append(values.size()).append("\r\n");

        for (String value : values)
            appendBulk(response, value);

        out.write(response.toString().getBytes(StandardCharsets.UTF_8));
    }

    private static byte[] encodeArray(List<String> values) {
        StringBuilder response = new StringBuilder("*")
                .append(values.size()).append("\r\n");

        for (String value : values)
            appendBulk(response, value);

        return response.toString().getBytes(StandardCharsets.UTF_8);
    }

    private static void writePubSubResponse(
            OutputStream out, String action, String channel, int count
    ) throws IOException {

        StringBuilder response = new StringBuilder("*3\r\n");

        appendBulk(response, action);

        if (channel == null)
            response.append("$-1\r\n");
        else
            appendBulk(response, channel);

        response.append(":").append(count).append("\r\n");

        out.write(response.toString().getBytes(StandardCharsets.UTF_8));
        out.flush();
    }

    // =========================================================
    // SET
    // =========================================================

    private static void handleSet(List<String> args, OutputStream out)
            throws IOException {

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
                            DataSignatures.keyVersions.get(key), expectedVersion)
                            && DataSignatures.cache.remove(key, value)) {

                        DataSignatures.markModified(key);
                    }
                }
            }, ttlMillis, TimeUnit.MILLISECONDS);
        }

        persistAndPropagate(args);
        writeSimple(out, "OK");
    }

    // =========================================================
    // REPLICATION
    // =========================================================

    private static void sendFullResync(OutputStream out) throws IOException {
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
    }

    // =========================================================
    // LPOP
    // =========================================================

    private static void handleLPop(List<String> args, OutputStream out)
            throws IOException {

        requireArgs(args, 2);

        if (args.size() > 3)
            throw new IllegalArgumentException("Wrong number of arguments for LPOP");

        String key = args.get(1);
        List<String> list = DataSignatures.listKeys.get(key);

        if (args.size() == 3) {
            int count = Integer.parseInt(args.get(2));

            if (count < 0)
                throw new IllegalArgumentException("Count cannot be negative");

            if (list == null || count == 0) {
                writeArrayBulk(out, List.of());
                return;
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

            if (!removed.isEmpty())
                persistAndPropagate(args);

            writeArrayBulk(out, removed);
            return;
        }

        if (list == null) {
            writeNullBulk(out);
            return;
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
            writeNullBulk(out);
            return;
        }

        persistAndPropagate(args);
        writeBulk(out, element);
    }

    // =========================================================
    // BLPOP
    // =========================================================

    private static void handleBLPop(List<String> args, OutputStream out)
            throws IOException, InterruptedException {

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

        List<String> list =
                DataSignatures.listKeys.computeIfAbsent(key, k -> new ArrayList<>());

        String element = null;

        synchronized (list) {
            while (list.isEmpty()) {
                if (timeout == 0) {
                    list.wait();
                } else {
                    long remaining = timeoutNanos - (System.nanoTime() - startTime);

                    if (remaining <= 0)
                        break;

                    list.wait(
                            remaining / 1_000_000,
                            (int) (remaining % 1_000_000)
                    );
                }
            }
        }

        synchronized (DataSignatures.keyVersions) {
            synchronized (list) {
                if (!list.isEmpty()) {
                    element = list.remove(0);
                    DataSignatures.markModified(key);
                }
            }
        }

        if (element == null) {
            out.write("*-1\r\n".getBytes(StandardCharsets.UTF_8));
            return;
        }

        persistAndPropagate(List.of("LPOP", key));

        StringBuilder response = new StringBuilder("*2\r\n");
        appendBulk(response, key);
        appendBulk(response, element);

        out.write(response.toString().getBytes(StandardCharsets.UTF_8));
    }

    // =========================================================
    // XADD
    // =========================================================

    private static void handleXAdd(List<String> args, OutputStream out)
            throws IOException {

        if (args.size() < 5 || (args.size() - 3) % 2 != 0)
            throw new IllegalArgumentException("Wrong number of arguments for XADD");

        String key = args.get(1);
        String id = args.get(2);

        Map<String, String> fields = new LinkedHashMap<>();

        for (int i = 3; i < args.size(); i += 2)
            fields.put(args.get(i), args.get(i + 1));

        List<StreamEntry> stream =
                DataSignatures.streams.computeIfAbsent(key, k -> new ArrayList<>());

        synchronized (DataSignatures.keyVersions) {
            synchronized (stream) {

                String lastId = stream.isEmpty()
                        ? null
                        : stream.get(stream.size() - 1).id();

                StreamId last = lastId == null
                        ? new StreamId(-1, -1)
                        : parseStreamId(lastId, false);

                if (id.equals("*") || id.endsWith("-*")) {
                    long timestamp = id.equals("*")
                            ? System.currentTimeMillis()
                            : Long.parseLong(id.substring(0, id.length() - 2));

                    if (timestamp < 0 || timestamp < last.milliseconds())
                        throw new IllegalArgumentException(
                                "The ID specified in XADD is equal or smaller than the target stream top item"
                        );

                    long sequence = timestamp == 0 ? 1 : 0;

                    if (timestamp == last.milliseconds())
                        sequence = last.sequence() + 1;

                    id = timestamp + "-" + sequence;
                }

                StreamId parsed = parseStreamId(id, false);

                if (parsed.milliseconds() == 0 && parsed.sequence() == 0)
                    throw new IllegalArgumentException(
                            "The ID specified in XADD must be greater than 0-0"
                    );

                if (lastId != null && compareStreamIds(id, lastId) <= 0)
                    throw new IllegalArgumentException(
                            "The ID specified in XADD is equal or smaller than the target stream top item"
                    );

                stream.add(new StreamEntry(id, fields));

                DataSignatures.markModified(key);
                stream.notifyAll();
            }
        }

        List<String> persistedArgs = new ArrayList<>(args);
        persistedArgs.set(2, id);

        persistAndPropagate(persistedArgs);
        writeBulk(out, id);
    }

    // =========================================================
    // STREAM ID
    // =========================================================

    private record StreamId(long milliseconds, long sequence) {}

    private static StreamId parseStreamId(String id, boolean upperBound) {
        if (id.equals("-"))
            return new StreamId(Long.MIN_VALUE, Long.MIN_VALUE);

        if (id.equals("+"))
            return new StreamId(Long.MAX_VALUE, Long.MAX_VALUE);

        String[] parts = id.split("-", -1);

        if (parts.length == 1) {
            long milliseconds = Long.parseLong(parts[0]);

            return new StreamId(
                    milliseconds,
                    upperBound ? Long.MAX_VALUE : 0
            );
        }

        if (parts.length != 2)
            throw new IllegalArgumentException("Invalid stream ID");

        long milliseconds = Long.parseLong(parts[0]);
        long sequence = Long.parseLong(parts[1]);

        if (milliseconds < 0 || sequence < 0)
            throw new IllegalArgumentException("Invalid stream ID");

        return new StreamId(milliseconds, sequence);
    }

    private static int compareStreamIds(String a, String b) {
        StreamId x = parseStreamId(a, false);
        StreamId y = parseStreamId(b, false);

        int result = Long.compare(x.milliseconds(), y.milliseconds());

        return result != 0
                ? result
                : Long.compare(x.sequence(), y.sequence());
    }

    // =========================================================
    // XRANGE
    // =========================================================

    private static void handleXRange(List<String> args, OutputStream out)
            throws IOException {

        requireArgs(args, 4);

        String key = args.get(1);
        String start = args.get(2);
        String end = args.get(3);

        List<StreamEntry> stream = DataSignatures.streams.get(key);
        List<StreamEntry> matches = new ArrayList<>();

        if (stream != null) {
            synchronized (stream) {
                for (StreamEntry entry : stream) {
                    boolean afterStart = start.equals("-") ||
                            compareStreamIds(entry.id(), start) >= 0;

                    boolean beforeEnd = end.equals("+") ||
                            compareStreamIds(entry.id(), end) <= 0;

                    if (afterStart && beforeEnd)
                        matches.add(entry);
                }
            }
        }

        writeStreamEntries(out, matches);
    }

    // =========================================================
    // XREAD
    // =========================================================

    private static void handleXRead(List<String> args, OutputStream out)
            throws IOException, InterruptedException {

        requireArgs(args, 2);

        if (args.get(1).equalsIgnoreCase("BLOCK")) {
            handleXReadBlock(args, out);
            return;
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

                // Fix: use an effectively-final variable inside the lambda.
                final String comparisonId = startId;

                List<StreamEntry> matches = stream.stream()
                        .filter(e -> compareStreamIds(e.id(), comparisonId) > 0)
                        .toList();

                if (!matches.isEmpty())
                    found.put(key, matches);
            }
        }

        writeStreamResults(out, found);
    }

    private static void handleXReadBlock(List<String> args, OutputStream out)
            throws IOException, InterruptedException {

        if (args.size() != 6 ||
                !args.get(3).equalsIgnoreCase("STREAMS"))
            throw new IllegalArgumentException("Invalid XREAD BLOCK syntax");

        long timeout = Long.parseLong(args.get(2));

        if (timeout < 0)
            throw new IllegalArgumentException("Invalid XREAD timeout");

        String key = args.get(4);
        String startId = args.get(5);

        List<StreamEntry> stream =
                DataSignatures.streams.computeIfAbsent(key, k -> new ArrayList<>());

        long startTime = System.nanoTime();

        List<StreamEntry> result = new ArrayList<>();

        synchronized (stream) {
            if (startId.equals("$")) {
                startId = stream.isEmpty()
                        ? "0-0"
                        : stream.get(stream.size() - 1).id();
            }

            // Fix: capture a final variable in the stream filter.
            final String comparisonId = startId;

            while (true) {
                result = stream.stream()
                        .filter(e -> compareStreamIds(e.id(), comparisonId) > 0)
                        .toList();

                if (!result.isEmpty())
                    break;

                if (timeout == 0) {
                    stream.wait();
                } else {
                    long elapsed = (System.nanoTime() - startTime) / 1_000_000;
                    long remaining = timeout - elapsed;

                    if (remaining <= 0)
                        break;

                    stream.wait(remaining);
                }
            }
        }

        if (result.isEmpty()) {
            out.write("*-1\r\n".getBytes(StandardCharsets.UTF_8));
            return;
        }

        Map<String, List<StreamEntry>> found = new LinkedHashMap<>();
        found.put(key, result);

        writeStreamResults(out, found);
    }

    private static void writeStreamEntries(
            OutputStream out,
            List<StreamEntry> entries
    ) throws IOException {

        StringBuilder response = new StringBuilder("*")
                .append(entries.size()).append("\r\n");

        for (StreamEntry entry : entries)
            appendStreamEntry(response, entry);

        out.write(response.toString().getBytes(StandardCharsets.UTF_8));
    }

    private static void writeStreamResults(
            OutputStream out,
            Map<String, List<StreamEntry>> streams
    ) throws IOException {

        StringBuilder response = new StringBuilder("*")
                .append(streams.size()).append("\r\n");

        streams.forEach((key, entries) -> {
            response.append("*2\r\n");
            appendBulk(response, key);

            response.append("*").append(entries.size()).append("\r\n");

            for (StreamEntry entry : entries)
                appendStreamEntry(response, entry);
        });

        out.write(response.toString().getBytes(StandardCharsets.UTF_8));
    }

    private static void appendStreamEntry(
            StringBuilder response,
            StreamEntry entry
    ) {
        response.append("*2\r\n");
        appendBulk(response, entry.id());

        response.append("*").append(entry.fields().size() * 2).append("\r\n");

        entry.fields().forEach((field, value) -> {
            appendBulk(response, field);
            appendBulk(response, value);
        });
    }

    // =========================================================
    // BIT COMMANDS
    // =========================================================

    private static void handleSetBit(List<String> args, OutputStream out)
            throws IOException {

        requireArgs(args, 4);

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

        persistAndPropagate(args);
        writeInteger(out, oldBit);
    }

    private static void handleGetBit(List<String> args, OutputStream out)
            throws IOException {

        requireArgs(args, 3);

        String key = args.get(1);
        long offset = Long.parseLong(args.get(2));

        if (offset < 0)
            throw new IllegalArgumentException("Invalid bit offset");

        String current = DataSignatures.cache.get(key);

        if (current == null || offset >= (long) current.length() * 8) {
            writeInteger(out, 0);
            return;
        }

        byte[] data = current.getBytes(StandardCharsets.ISO_8859_1);

        int byteIndex = (int) (offset / 8);
        int bitIndex = 7 - (int) (offset % 8);

        int bit = (data[byteIndex] & (1 << bitIndex)) == 0 ? 0 : 1;

        writeInteger(out, bit);
    }

    private static void handleBitCount(List<String> args, OutputStream out)
            throws IOException {

        if (args.size() != 2 && args.size() != 4)
            throw new IllegalArgumentException("Invalid BITCOUNT arguments");

        String value = DataSignatures.cache.get(args.get(1));

        if (value == null) {
            writeInteger(out, 0);
            return;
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

        writeInteger(out, count);
    }

    private static void handleBitOp(List<String> args, OutputStream out)
            throws IOException {

        requireArgs(args, 4);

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

        persistAndPropagate(args);
        writeInteger(out, result.length);
    }

    // =========================================================
    // GEO COMMANDS
    // =========================================================

    private static final double MIN_LAT = -85.05112878;
    private static final double MAX_LAT = 85.05112878;
    private static final double MIN_LON = -180.0;
    private static final double MAX_LON = 180.0;
    private static final double EARTH_RADIUS_IN_METERS = 6372797.560856;
    private static final int GEOHASH_STEP = 26;
    private static final double GEOHASH_SCALE = 1L << GEOHASH_STEP;

    private static void handleGeoAdd(List<String> args, OutputStream out)
            throws IOException {

        if (args.size() < 5 || (args.size() - 2) % 3 != 0)
            throw new IllegalArgumentException("Invalid GEOADD arguments");

        String key = args.get(1);

        // Validate every coordinate before modifying anything.
        for (int i = 2; i < args.size(); i += 3) {
            double longitude = Double.parseDouble(args.get(i));
            double latitude = Double.parseDouble(args.get(i + 1));
            validateCoordinates(longitude, latitude);
        }

        SortedSetEntries sortedSet =
                DataSignatures.sortedSets.computeIfAbsent(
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

                    double score = geoHash(longitude, latitude);

                    SetEntry previous = sortedSet.getEntry(member);

                    if (previous == null ||
                            Double.compare(previous.score(), score) != 0)
                        changed = true;

                    // Store the coordinates represented by the geohash cell.
                    double[] point = decodeGeoHash(score);

                    added += sortedSet.addGeo(
                            score, member, point[0], point[1]
                    );
                }

                if (changed)
                    DataSignatures.markModified(key);
            }
        }

        if (changed)
            persistAndPropagate(args);

        writeInteger(out, added);
    }

    private static void validateCoordinates(double longitude, double latitude) {
        if (!Double.isFinite(longitude) ||
                !Double.isFinite(latitude) ||
                longitude < MIN_LON || longitude > MAX_LON ||
                latitude < MIN_LAT || latitude > MAX_LAT)
            throw new IllegalArgumentException(
                    "Invalid longitude,latitude pair"
            );
    }

    private static double geoHash(double longitude, double latitude) {
        double minLon = MIN_LON, maxLon = MAX_LON;
        double minLat = MIN_LAT, maxLat = MAX_LAT;

        long hash = 0;

        for (int i = 0; i < GEOHASH_STEP; i++) {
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

        return (double) hash;
    }

    private static long compactGeoBits(long value) {
        value &= 0x5555555555555555L;
        value = (value | (value >>> 1)) & 0x3333333333333333L;
        value = (value | (value >>> 2)) & 0x0F0F0F0F0F0F0F0FL;
        value = (value | (value >>> 4)) & 0x00FF00FF00FF00FFL;
        value = (value | (value >>> 8)) & 0x0000FFFF0000FFFFL;
        value = (value | (value >>> 16)) & 0x00000000FFFFFFFFL;
        return value;
    }

    // Returns [longitude, latitude].
    private static double[] decodeGeoHash(double score) {
        long bits = (long) score;

        // Even bit positions represent latitude.
        // Odd bit positions represent longitude.
        long latIndex = compactGeoBits(bits);
        long lonIndex = compactGeoBits(bits >>> 1);

        double latitude = MIN_LAT
                + ((latIndex + 0.5) / GEOHASH_SCALE)
                * (MAX_LAT - MIN_LAT);

        double longitude = MIN_LON
                + ((lonIndex + 0.5) / GEOHASH_SCALE)
                * (MAX_LON - MIN_LON);

        return new double[]{longitude, latitude};
    }

    private static void handleGeoPos(List<String> args, OutputStream out)
            throws IOException {

        requireArgs(args, 3);

        SortedSetEntries sortedSet =
                DataSignatures.sortedSets.get(args.get(1));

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

                    double[] point = decodeGeoHash(entry.score());

                    response.append("*2\r\n");
                    appendBulk(response, String.valueOf(point[0]));
                    appendBulk(response, String.valueOf(point[1]));
                }
            }
        } else {
            for (int i = 2; i < args.size(); i++)
                response.append("*-1\r\n");
        }

        out.write(response.toString().getBytes(StandardCharsets.UTF_8));
    }

    private static void handleGeoDist(List<String> args, OutputStream out)
            throws IOException {

        if (args.size() != 4 && args.size() != 5)
            throw new IllegalArgumentException("Invalid GEODIST arguments");

        SortedSetEntries sortedSet =
                DataSignatures.sortedSets.get(args.get(1));

        if (sortedSet == null) {
            writeNullBulk(out);
            return;
        }

        SetEntry first;
        SetEntry second;

        synchronized (sortedSet) {
            first = sortedSet.getEntry(args.get(2));
            second = sortedSet.getEntry(args.get(3));
        }

        if (first == null || second == null) {
            writeNullBulk(out);
            return;
        }

        double[] point1 = decodeGeoHash(first.score());
        double[] point2 = decodeGeoHash(second.score());

        double distance = geoDistance(
                point1[0], point1[1],
                point2[0], point2[1]
        );

        String unit = args.size() == 5
                ? args.get(4).toLowerCase(Locale.ROOT)
                : "m";

        distance = switch (unit) {
            case "m" -> distance;
            case "km" -> distance / 1000.0;
            case "mi" -> distance / 1609.344;
            case "ft" -> distance / 0.3048;
            default -> throw new IllegalArgumentException(
                    "Invalid distance unit"
            );
        };

        writeBulk(out, BigDecimal.valueOf(distance).toPlainString());
    }

    private static void handleGeoSearch(List<String> args, OutputStream out)
            throws IOException {

        if (args.size() != 8 ||
                !args.get(2).equalsIgnoreCase("FROMLONLAT") ||
                !args.get(5).equalsIgnoreCase("BYRADIUS"))
            throw new IllegalArgumentException("Invalid GEOSEARCH syntax");

        String key = args.get(1);

        double longitude = Double.parseDouble(args.get(3));
        double latitude = Double.parseDouble(args.get(4));
        double radius = Double.parseDouble(args.get(6));

        validateCoordinates(longitude, latitude);

        if (!Double.isFinite(radius) || radius < 0)
            throw new IllegalArgumentException("Invalid radius");

        String unit = args.get(7).toLowerCase(Locale.ROOT);

        radius = switch (unit) {
            case "m" -> radius;
            case "km" -> radius * 1000.0;
            case "mi" -> radius * 1609.344;
            case "ft" -> radius * 0.3048;
            default -> throw new IllegalArgumentException(
                    "Invalid distance unit"
            );
        };

        if (!Double.isFinite(radius))
            throw new IllegalArgumentException("Radius out of range");

        SortedSetEntries sortedSet =
                DataSignatures.sortedSets.get(key);

        List<String> members = new ArrayList<>();

        if (sortedSet != null) {
            synchronized (sortedSet) {
                for (SetEntry entry : sortedSet.SearchbyScore) {
                    double[] point = decodeGeoHash(entry.score());

                    double distance = geoDistance(
                            longitude, latitude,
                            point[0], point[1]
                    );

                    if (distance <= radius)
                        members.add(entry.member());
                }
            }
        }

        writeArrayBulk(out, members);
    }

    private static double geoDistance(
            double lon1, double lat1,
            double lon2, double lat2) {

        double lon1r = Math.toRadians(lon1);
        double lon2r = Math.toRadians(lon2);
        double lat1r = Math.toRadians(lat1);
        double lat2r = Math.toRadians(lat2);

        double u = Math.sin((lat2r - lat1r) / 2.0);
        double v = Math.sin((lon2r - lon1r) / 2.0);

        double a = u * u
                + Math.cos(lat1r) * Math.cos(lat2r) * v * v;

        a = Math.max(0.0, Math.min(1.0, a));

        return 2.0 * EARTH_RADIUS_IN_METERS
                * Math.asin(Math.sqrt(a));
    }


    // =========================================================
    // ACL
    // =========================================================

    private static void handleAcl(
            List<String> args,
            OutputStream out,
            ConnectionThread connection
    ) throws IOException, NoSuchAlgorithmException {

        requireArgs(args, 2);

        String subcommand = args.get(1).toUpperCase(Locale.ROOT);

        switch (subcommand) {

            case "WHOAMI": {
                if (connection == null || !connection.isAuthenticated()) {
                    out.write("-NOAUTH Authentication required.\r\n"
                            .getBytes(StandardCharsets.UTF_8));
                    break;
                }

                writeBulk(out, connection.getAuthenticatedUser());
                break;
            }

            case "SETUSER": {
                requireArgs(args, 3);

                String username = args.get(2);

                ACLUser user = DataSignatures.users.computeIfAbsent(
                        username, k -> new ACLUser()
                );

                synchronized (user) {
                    for (int i = 3; i < args.size(); i++) {
                        String rule = args.get(i);

                        if (rule.startsWith(">")) {
                            String password = rule.substring(1);

                            user.passwords.add(hashPassword(password));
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

                writeSimple(out, "OK");
                break;
            }

            case "GETUSER": {
                requireArgs(args, 3);

                ACLUser user = DataSignatures.users.get(args.get(2));

                if (user == null) {
                    writeNullBulk(out);
                    break;
                }

                StringBuilder response = new StringBuilder("*4\r\n");

                appendBulk(response, "flags");

                synchronized (user) {
                    List<String> flags = new ArrayList<>();

                    if (user.nopass)
                        flags.add("nopass");

                    response.append("*").append(flags.size()).append("\r\n");

                    for (String flag : flags)
                        appendBulk(response, flag);

                    appendBulk(response, "passwords");

                    response.append("*").append(user.passwords.size()).append("\r\n");

                    for (String password : user.passwords)
                        appendBulk(response, password);
                }

                out.write(response.toString().getBytes(StandardCharsets.UTF_8));
                break;
            }

            default:
                writeError(out, "Unknown ACL subcommand");
        }
    }

    private static void handleAuth(
            List<String> args,
            OutputStream out,
            ConnectionThread connection
    ) throws IOException, NoSuchAlgorithmException {

        if (args.size() != 3)
            throw new IllegalArgumentException("Wrong number of arguments for AUTH");

        if (connection == null) {
            writeError(out, "Authentication is unavailable in this context");
            return;
        }

        String username = args.get(1);
        String password = args.get(2);

        ACLUser user = DataSignatures.users.get(username);

        if (user == null) {
            out.write("-WRONGPASS invalid username-password pair\r\n"
                    .getBytes(StandardCharsets.UTF_8));
            return;
        }

        boolean valid;

        synchronized (user) {
            valid = user.passwords.contains(hashPassword(password));
        }

        if (!valid) {
            out.write("-WRONGPASS invalid username-password pair\r\n"
                    .getBytes(StandardCharsets.UTF_8));
            return;
        }

        connection.setAuthenticatedUser(username);
        writeSimple(out, "OK");
    }

    private static String hashPassword(String password)
            throws NoSuchAlgorithmException {

        MessageDigest digest = MessageDigest.getInstance("SHA-256");
        byte[] hash = digest.digest(password.getBytes(StandardCharsets.UTF_8));

        StringBuilder result = new StringBuilder();

        for (byte b : hash)
            result.append(String.format("%02x", b & 0xff));

        return result.toString();
    }
}