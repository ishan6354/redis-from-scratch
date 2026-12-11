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
import java.util.*;
import java.util.concurrent.*;
import java.util.regex.Pattern;

public class CommandHandler {

    public static void handle(List<String> args, OutputStream outputStream,
                              boolean[] inTransaction, List<List<String>> transactionQueue,
                              Map<String, Long> watchedKeys, ConnectionThread connection) throws IOException, InterruptedException {

        String command = args.getFirst().toUpperCase(), header;
        final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(1);

        if (DataSignatures.clientSubscriptions.containsKey(outputStream)) {

            Set<String> allowedCommands = Set.of(
                    "SUBSCRIBE",
                    "UNSUBSCRIBE",
                    "PSUBSCRIBE",
                    "PUNSUBSCRIBE",
                    "PING",
                    "QUIT"
            );

            if (!allowedCommands.contains(command)) {
                String response = "-ERR Can't execute '"
                        + command.toLowerCase()
                        + "' in subscribed mode\r\n";

                outputStream.write(response.getBytes(StandardCharsets.UTF_8));
                outputStream.flush();
                return;
            }
        }

        if (inTransaction[0] && !List.of("EXEC", "DISCARD", "MULTI", "WATCH", "UNWATCH").contains(command)) {
            transactionQueue.add(new ArrayList<>(args));
            outputStream.write("+QUEUED\r\n".getBytes(StandardCharsets.UTF_8));
        } else {
            switch (command) {

                case "PING": {

                    if (DataSignatures.clientSubscriptions.containsKey(outputStream)) {
                        String response =
                                "*2\r\n" +
                                        "$4\r\npong\r\n" +
                                        "$" + "".getBytes(StandardCharsets.UTF_8).length + "\r\n" + "\r\n";

                        outputStream.write(response.getBytes(StandardCharsets.UTF_8));
                        outputStream.flush();

                    } else {
                        outputStream.write("+PONG\r\n".getBytes(StandardCharsets.UTF_8));
                    }

                    break;
                }

                case "REPLCONF":

                    if (args.get(1).equalsIgnoreCase("ACK")) {
                        ReplicationManager.acknowledge(
                                outputStream,
                                Long.parseLong(args.get(2))
                        );
                        break;
                    }
                    outputStream.write("+OK\r\n".getBytes(StandardCharsets.UTF_8));
                    break;

                case "PSYNC":
                    outputStream.write("+FULLRESYNC 8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb 0\r\n".getBytes(StandardCharsets.UTF_8));
                    byte[] emptyRDB = Base64.getDecoder().decode(
                            "UkVESVMwMDEx+glyZWRpcy12ZXIFNy4yLjD6CnJlZGlzLWJpdHPAQPoFY3RpbWXCbQi8ZfoIdXNlZC1tZW3CsMQQAPoIYW9mLWJhc2XAAP/wbjv+wP9aog==");
                    outputStream.write(("$" + emptyRDB.length + "\r\n").getBytes(StandardCharsets.UTF_8));
                    outputStream.write(emptyRDB);
                    ReplicationManager.addReplica(outputStream);
                    break;

                case "ECHO":{
                    byte[] message = args.get(1).getBytes();
                    outputStream.write(("$" + message.length + "\r\n").getBytes());
                    outputStream.write(message);
                    outputStream.write("\r\n".getBytes());
                    break;}

                case "SET":
                    DataSignatures.cache.put(args.get(1), args.get(2));
                    DataSignatures.markModified(args.get(1));

                    if (args.size() == 5) {
                        long ttl = Long.parseLong(args.get(4));
                        if (args.get(3).equalsIgnoreCase("EX")) ttl *= 1000;
                        scheduler.schedule(() -> DataSignatures.cache.remove(args.get(1)), ttl, TimeUnit.MILLISECONDS);
                    }

                    AOFWriter.append(args);

                    if (!ServerConfig.isReplica && !PersistenceConfig.isReplaying())
                        ReplicationManager.propagateCommand(args);

                    outputStream.write("+OK\r\n".getBytes(StandardCharsets.UTF_8));
                    break;

                case "GET": {
                    String value = DataSignatures.cache.get(args.get(1));

                    if (value == null)
                        outputStream.write("$-1\r\n".getBytes());
                    else {
                        byte[] data = value.getBytes();
                        outputStream.write(("$" + data.length + "\r\n").getBytes());
                        outputStream.write(data);
                        outputStream.write("\r\n".getBytes());
                    }

                    break;
                }

                case "RPUSH":
                case "LPUSH": {
                    List<String> list = DataSignatures.listKeys.computeIfAbsent(args.get(1), k -> new ArrayList<>());
                    int size;

                    synchronized (list) {
                        for (int i = 2; i < args.size(); i++)
                            if (command.equals("RPUSH"))
                                list.add(args.get(i));
                            else
                                list.addFirst(args.get(i));

                        DataSignatures.markModified(args.get(1));
                        list.notifyAll();
                        size = list.size();
                    }

                    AOFWriter.append(args);

                    outputStream.write((":" + size + "\r\n").getBytes());
                    break;
                }

                case "LLEN": {
                    List<String> list = DataSignatures.listKeys.get(args.get(1));
                    int size = 0;

                    if (list != null)
                        synchronized (list) {
                            size = list.size();
                        }

                    outputStream.write((":" + size + "\r\n").getBytes(StandardCharsets.UTF_8));
                    break;
                }

                case "LRANGE": {
                    List<String> list = DataSignatures.listKeys.get(args.get(1));
                    List<String> result = new ArrayList<>();

                    if (list != null)
                        synchronized (list) {
                            int size = list.size();
                            int start = Integer.parseInt(args.get(2)), stop = Integer.parseInt(args.get(3));

                            if (start < 0) start += size;
                            if (stop < 0) stop += size;

                            start = Math.max(0, start);
                            stop = Math.min(size - 1, stop);

                            if (start < size && start <= stop)
                                for (int i = start; i <= stop; i++)
                                    result.add(list.get(i));
                        }

                    StringBuilder res = new StringBuilder("*").append(result.size()).append("\r\n");

                    for (String element : result) {
                        byte[] bytes = element.getBytes(StandardCharsets.UTF_8);
                        res.append("$").append(bytes.length).append("\r\n").append(element).append("\r\n");
                    }

                    outputStream.write(res.toString().getBytes(StandardCharsets.UTF_8));
                    break;
                }

                case "LPOP": {
                    List<String> list = DataSignatures.listKeys.get(args.get(1));
                    String response;
                    boolean removed = false;

                    if (list == null)
                        response = args.size() == 2 ? "$-1\r\n" : "*0\r\n";

                    else
                        synchronized (list) {
                            if (list.isEmpty())
                                response = args.size() == 2 ? "$-1\r\n" : "*0\r\n";

                            else if (args.size() == 2) {
                                String element = list.removeFirst();
                                removed = true;

                                DataSignatures.markModified(args.get(1));

                                byte[] bytes = element.getBytes(StandardCharsets.UTF_8);
                                response = "$" + bytes.length + "\r\n" + element + "\r\n";
                            }

                            else {
                                int count = Integer.parseInt(args.get(2));
                                int removeCount = Math.min(count, list.size());

                                List<String> removedElements = new ArrayList<>();

                                for (int i = 0; i < removeCount; i++)
                                    removedElements.add(list.removeFirst());

                                if (removeCount > 0) {
                                    removed = true;
                                    DataSignatures.markModified(args.get(1));
                                }

                                StringBuilder sb = new StringBuilder("*").append(removedElements.size()).append("\r\n");

                                for (String element : removedElements) {
                                    byte[] bytes = element.getBytes(StandardCharsets.UTF_8);
                                    sb.append("$").append(bytes.length).append("\r\n")
                                            .append(element).append("\r\n");
                                }

                                response = sb.toString();
                            }
                        }

                    if (removed)
                        AOFWriter.append(args);

                    outputStream.write(response.getBytes(StandardCharsets.UTF_8));
                    break;
                }

                case "BLPOP": {
                    double timeout = Double.parseDouble(args.get(2));
                    List<String> list = DataSignatures.listKeys.computeIfAbsent(args.get(1), k -> new ArrayList<>());

                    StringBuilder response = new StringBuilder();
                    boolean removed = false;

                    synchronized (list) {
                        long deadline = System.nanoTime() + (long) (timeout * 1_000_000_000L);

                        while (list.isEmpty()) {
                            if (timeout == 0)
                                list.wait();
                            else {
                                long remaining = deadline - System.nanoTime();

                                if (remaining <= 0)
                                    break;

                                list.wait(remaining / 1_000_000, (int) (remaining % 1_000_000));
                            }
                        }

                        if (list.isEmpty())
                            response.append("*-1\r\n");

                        else {
                            String element = list.removeFirst();
                            removed = true;

                            DataSignatures.markModified(args.get(1));

                            response.append("*2\r\n$")
                                    .append(args.get(1).getBytes(StandardCharsets.UTF_8).length)
                                    .append("\r\n")
                                    .append(args.get(1))
                                    .append("\r\n");

                            byte[] bytes = element.getBytes(StandardCharsets.UTF_8);

                            response.append("$")
                                    .append(bytes.length)
                                    .append("\r\n")
                                    .append(element)
                                    .append("\r\n");
                        }
                    }

                    if (removed)
                        AOFWriter.append(List.of("LPOP", args.get(1)));

                    outputStream.write(response.toString().getBytes(StandardCharsets.UTF_8));
                    break;
                }

                case "TYPE": {
                    String key = args.get(1);

                    String response = DataSignatures.cache.containsKey(key) ? "+string\r\n"
                            : DataSignatures.listKeys.containsKey(key) ? "+list\r\n"
                            : DataSignatures.streams.containsKey(key) ? "+stream\r\n" : "+none\r\n";

                    outputStream.write(response.getBytes(StandardCharsets.UTF_8));
                    break;
                }

                case "XADD": {
                    String key = args.get(1), id = args.get(2), response;

                    Map<String, String> fields = new LinkedHashMap<>();

                    for (int i = 3; i < args.size(); i += 2)
                        fields.put(args.get(i), args.get(i + 1));

                    List<StreamEntry> stream = DataSignatures.streams.computeIfAbsent(key, k -> new ArrayList<>());

                    synchronized (stream) {
                        String[] last = stream.isEmpty() ? null : stream.getLast().id().split("-");

                        long lastTime = last == null ? -1 : Long.parseLong(last[0]);
                        long lastSeq = last == null ? -1 : Long.parseLong(last[1]);

                        if (id.equals("*") || id.endsWith("-*")) {
                            long timestamp = id.equals("*") ? System.currentTimeMillis()
                                    : Long.parseLong(id.substring(0, id.length() - 2));

                            if (timestamp < lastTime) {
                                outputStream.write("-ERR The ID specified in XADD is equal or smaller than the target stream top item\r\n".getBytes());
                                break;
                            }

                            long sequence = timestamp == 0 ? 1 : 0;

                            if (timestamp == lastTime)
                                sequence = lastSeq + 1;

                            id = timestamp + "-" + sequence;
                        }

                        String[] parts = id.split("-");

                        long time = Long.parseLong(parts[0]);
                        long seq = Long.parseLong(parts[1]);

                        if (time == 0 && seq == 0) {
                            outputStream.write("-ERR The ID specified in XADD must be greater than 0-0\r\n".getBytes());
                            break;
                        }

                        if (last != null && (time < lastTime || (time == lastTime && seq <= lastSeq))) {
                            outputStream.write("-ERR The ID specified in XADD is equal or smaller than the target stream top item\r\n".getBytes());
                            break;
                        }

                        stream.add(new StreamEntry(id, fields));

                        DataSignatures.markModified(key);
                        stream.notifyAll();
                    }

                    // Persist the actual generated ID, not "*".
                    List<String> aofArgs = new ArrayList<>(args);
                    aofArgs.set(2, id);

                    AOFWriter.append(aofArgs);

                    response = "$" + id.length() + "\r\n" + id + "\r\n";

                    outputStream.write(response.getBytes());
                    break;
                }

                case "XRANGE": {
                    String key = args.get(1), start = args.get(2), end = args.get(3);

                    Comparator<String> comparator = (a, b) -> {
                        String[] x = a.split("-"), y = b.split("-");

                        int cmp = Long.compare(Long.parseLong(x[0]), Long.parseLong(y[0]));

                        return cmp != 0 ? cmp : Long.compare(Long.parseLong(x[1]), Long.parseLong(y[1]));
                    };

                    List<StreamEntry> stream = DataSignatures.streams.get(key);
                    List<StreamEntry> matches;

                    if (stream == null)
                        matches = List.of();

                    else
                        synchronized (stream) {
                            matches = stream.stream()
                                    .filter(e -> (start.equals("-") || comparator.compare(e.id(), start) >= 0)
                                            && (end.equals("+") || comparator.compare(e.id(), end) <= 0))
                                    .toList();
                        }

                    StringBuilder result = new StringBuilder("*").append(matches.size()).append("\r\n");

                    for (StreamEntry e : matches) {
                        result.append("*2\r\n$").append(e.id().length()).append("\r\n").append(e.id())
                                .append("\r\n*").append(e.fields().size() * 2).append("\r\n");

                        e.fields().forEach((f, v) -> result.append("$").append(f.length()).append("\r\n")
                                .append(f).append("\r\n$").append(v.length()).append("\r\n").append(v).append("\r\n"));
                    }

                    outputStream.write(result.toString().getBytes());
                    break;
                }

                case "XREAD": {
                    switch (args.get(1).toUpperCase()) {

                        case "STREAMS": {
                            int n = (args.size() - 2) / 2;

                            List<String> keys = args.subList(2, 2 + n);
                            List<String> ids = args.subList(2 + n, args.size());

                            Comparator<String> cmp = (a, b) -> {
                                String[] x = a.split("-"), y = b.split("-");

                                int c = Long.compare(Long.parseLong(x[0]), Long.parseLong(y[0]));

                                return c != 0 ? c : Long.compare(Long.parseLong(x[1]), Long.parseLong(y[1]));
                            };

                            Map<String, List<StreamEntry>> found = new LinkedHashMap<>();

                            for (int i = 0; i < n; i++) {
                                String key = keys.get(i), id = ids.get(i);

                                List<StreamEntry> s = DataSignatures.streams.get(key);

                                if (s == null)
                                    continue;

                                synchronized (s) {
                                    List<StreamEntry> m = s.stream()
                                            .filter(e -> cmp.compare(e.id(), id) > 0)
                                            .toList();

                                    if (!m.isEmpty())
                                        found.put(key, m);
                                }
                            }

                            if (found.isEmpty()) {
                                outputStream.write("*-1\r\n".getBytes());
                                break;
                            }

                            StringBuilder r = new StringBuilder("*").append(found.size()).append("\r\n");

                            found.forEach((k, entries) -> {
                                r.append("*2\r\n$").append(k.length()).append("\r\n").append(k)
                                        .append("\r\n*").append(entries.size()).append("\r\n");

                                entries.forEach(e -> {
                                    r.append("*2\r\n$").append(e.id().length()).append("\r\n").append(e.id())
                                            .append("\r\n*").append(e.fields().size() * 2).append("\r\n");

                                    e.fields().forEach((f, v) -> r.append("$").append(f.length()).append("\r\n")
                                            .append(f).append("\r\n$").append(v.length()).append("\r\n").append(v).append("\r\n"));
                                });
                            });

                            outputStream.write(r.toString().getBytes());
                            break;
                        }

                        case "BLOCK": {
                            Comparator<String> comparator = (a, b) -> {
                                String[] x = a.split("-"), y = b.split("-");

                                int first = Long.compare(Long.parseLong(x[0]), Long.parseLong(y[0]));

                                return first != 0 ? first : Long.compare(Long.parseLong(x[1]), Long.parseLong(y[1]));
                            };

                            long timeout = Long.parseLong(args.get(2));

                            String key = args.get(4), startId = args.get(5);

                            List<StreamEntry> stream = DataSignatures.streams.computeIfAbsent(key, k -> new ArrayList<>());

                            long startTime = System.nanoTime();

                            if (startId.equals("$"))
                                synchronized (stream) {
                                    startId = stream.isEmpty() ? "0-0" : stream.getLast().id();
                                }

                            String lastId = startId;

                            synchronized (stream) {
                                while (true) {
                                    List<StreamEntry> result = stream.stream()
                                            .filter(e -> comparator.compare(e.id(), lastId) > 0)
                                            .toList();

                                    if (!result.isEmpty()) {
                                        StringBuilder response = new StringBuilder("*1\r\n*2\r\n$")
                                                .append(key.length()).append("\r\n").append(key)
                                                .append("\r\n*").append(result.size()).append("\r\n");

                                        for (StreamEntry e : result) {
                                            response.append("*2\r\n$").append(e.id().length()).append("\r\n")
                                                    .append(e.id()).append("\r\n*").append(e.fields().size() * 2).append("\r\n");

                                            for (var field : e.fields().entrySet())
                                                response.append("$").append(field.getKey().length()).append("\r\n")
                                                        .append(field.getKey()).append("\r\n$")
                                                        .append(field.getValue().length()).append("\r\n")
                                                        .append(field.getValue()).append("\r\n");
                                        }

                                        outputStream.write(response.toString().getBytes());
                                        outputStream.flush();
                                        break;
                                    }

                                    long elapsed = (System.nanoTime() - startTime) / 1_000_000;
                                    long remaining = timeout - elapsed;

                                    if (timeout != 0 && remaining <= 0) {
                                        outputStream.write("*-1\r\n".getBytes());
                                        break;
                                    }

                                    try {
                                        if (timeout == 0)
                                            stream.wait();
                                        else
                                            stream.wait(remaining);

                                    } catch (InterruptedException e) {
                                        Thread.currentThread().interrupt();
                                        break;
                                    }
                                }
                            }

                            break;
                        }
                    }

                    break;
                }

                case "INCR": {
                    String key = args.get(1);

                    try {
                        long val;

                        synchronized (DataSignatures.cache) {
                            String v = DataSignatures.cache.get(key);

                            val = v == null ? 1 : Math.addExact(Long.parseLong(v), 1);

                            DataSignatures.cache.put(key, String.valueOf(val));
                            DataSignatures.markModified(key);
                        }

                        // Persist only after successful increment.
                        AOFWriter.append(args);

                        if (!ServerConfig.isReplica && !PersistenceConfig.isReplaying())
                            ReplicationManager.propagateCommand(args);

                        outputStream.write((":" + val + "\r\n").getBytes());

                    } catch (NumberFormatException | ArithmeticException e) {
                        outputStream.write("-ERR value is not an integer or out of range\r\n".getBytes());
                    }

                    outputStream.flush();
                    break;
                }

                case "MULTI":
                    inTransaction[0] = true;
                    transactionQueue.clear();

                    outputStream.write("+OK\r\n".getBytes());
                    break;

                case "EXEC": {
                    if (!inTransaction[0]) {
                        outputStream.write("-ERR EXEC without MULTI\r\n".getBytes());
                        break;
                    }

                    boolean modified = false;

                    for (var entry : watchedKeys.entrySet())
                        if (!Objects.equals(DataSignatures.keyVersions.getOrDefault(entry.getKey(), 0L), entry.getValue())) {
                            modified = true;
                            break;
                        }

                    if (modified)
                        outputStream.write("*-1\r\n".getBytes());

                    else {
                        ByteArrayOutputStream temp = new ByteArrayOutputStream();

                        for (List<String> cmd : transactionQueue)
                            handle(cmd, temp, new boolean[]{false}, new ArrayList<>(), watchedKeys,connection);

                        outputStream.write(("*" + transactionQueue.size() + "\r\n").getBytes());
                        outputStream.write(temp.toByteArray());
                    }

                    transactionQueue.clear();
                    watchedKeys.clear();
                    inTransaction[0] = false;
                    break;
                }

                case "DISCARD":
                    if (!inTransaction[0]) {
                        outputStream.write("-ERR DISCARD without MULTI\r\n".getBytes());
                        break;
                    }

                    transactionQueue.clear();
                    watchedKeys.clear();
                    inTransaction[0] = false;

                    outputStream.write("+OK\r\n".getBytes());
                    break;

                case "WATCH":
                    if (inTransaction[0]) {
                        outputStream.write("-ERR WATCH inside MULTI is not allowed\r\n".getBytes());
                        break;
                    }

                    for (int i = 1; i < args.size(); i++) {
                        String key = args.get(i);
                        watchedKeys.put(key, DataSignatures.keyVersions.getOrDefault(key, 0L));
                    }

                    outputStream.write("+OK\r\n".getBytes());
                    break;

                case "UNWATCH":
                    watchedKeys.clear();
                    outputStream.write("+OK\r\n".getBytes());
                    break;

                case "INFO": {
                    String role = ServerConfig.isReplica ? "slave" : "master";

                    String info = args.contains("replication")
                            ? "# replication.Replication\r\nrole:" + role + "\r\nconnected_slaves:0\r\n"
                            + "master_replid:8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb\r\nmaster_repl_offset:0\r\n"
                            : "";

                    byte[] bytes = info.getBytes(StandardCharsets.UTF_8);

                    outputStream.write(("$" + bytes.length + "\r\n").getBytes(StandardCharsets.UTF_8));
                    outputStream.write(bytes);
                    outputStream.write("\r\n".getBytes(StandardCharsets.UTF_8));
                    break;
                }

                case "WAIT": {
                    int required = Integer.parseInt(args.get(1));
                    long timeout = Long.parseLong(args.get(2));

                    long offset = ReplicationManager.getMasterOffset();

                    ReplicationManager.propagateCommand(
                            List.of("REPLCONF", "GETACK", "*"), false
                    );

                    try {
                        int count = ReplicationManager.waitForReplicas(offset, required, timeout);

                        outputStream.write((":" + count + "\r\n").getBytes(StandardCharsets.UTF_8));

                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        outputStream.write((":0\r\n").getBytes(StandardCharsets.UTF_8));
                    }

                    break;
                }

                case "CONFIG": {
                    if (args.get(1).equalsIgnoreCase("GET")) {
                        String key = args.get(2);
                        String value = "";

                        switch (key.toLowerCase()) {
                            case "dir":
                                value = PersistenceConfig.getDir();
                                break;

                            case "dbfilename":
                                value = PersistenceConfig.getDbfilename();
                                break;

                            case "appendonly":
                                value = PersistenceConfig.getAppendonly();
                                break;

                            case "appenddirname":
                                value = PersistenceConfig.getAppenddirname();
                                break;

                            case "appendfilename":
                                value = PersistenceConfig.getAppendfilename();
                                break;

                            case "appendfsync":
                                value = PersistenceConfig.getAppendfsync();
                                break;
                        }

                        String response = "*2\r\n"
                                + "$" + key.length() + "\r\n" + key + "\r\n"
                                + "$" + value.getBytes(StandardCharsets.UTF_8).length
                                + "\r\n" + value + "\r\n";

                        outputStream.write(response.getBytes(StandardCharsets.UTF_8));
                    }

                    break;
                }

                case "KEYS": {
                    String pattern = args.get(1);

                    Set<String> keys = new HashSet<>();

                    keys.addAll(DataSignatures.cache.keySet());
                    keys.addAll(DataSignatures.streams.keySet());
                    keys.addAll(DataSignatures.listKeys.keySet());

                    Pattern regex = Pattern.compile(globtoRegex.globToRegex(pattern));

                    List<String> matchingKeys = new ArrayList<>();

                    for (String key : keys)
                        if (regex.matcher(key).matches())
                            matchingKeys.add(key);

                    StringBuilder response = new StringBuilder();

                    response.append("*").append(matchingKeys.size()).append("\r\n");

                    for (String key : matchingKeys) {
                        byte[] bytes = key.getBytes(StandardCharsets.UTF_8);

                        response.append("$").append(bytes.length).append("\r\n");
                        response.append(key).append("\r\n");
                    }

                    outputStream.write(response.toString().getBytes(StandardCharsets.UTF_8));
                    outputStream.flush();

                    break;
                }
                case "SUBSCRIBE": {

                    String channel = args.get(1);

                    DataSignatures.subscribe(outputStream, channel);
                    int count = DataSignatures.clientSubscriptions
                            .get(outputStream)
                            .size();

                    String response =
                            "*3\r\n" +
                                    "$9\r\nsubscribe\r\n" +
                                    "$" + channel.getBytes(StandardCharsets.UTF_8).length + "\r\n" +
                                    channel + "\r\n" +
                                    ":" + count + "\r\n";

                    outputStream.write(response.getBytes(StandardCharsets.UTF_8));
                    outputStream.flush();

                    break;
                }

                case "PUBLISH": {

                    String channel = args.get(1);
                    String message = args.get(2);

                    Set<OutputStream> clients = DataSignatures.subscriptions.get(channel);

                    int count = clients == null ? 0 : clients.size();

                    if (clients != null) {

                        String response =
                                "*3\r\n" +
                                        "$7\r\nmessage\r\n" +
                                        "$" + channel.getBytes(StandardCharsets.UTF_8).length + "\r\n" +
                                        channel + "\r\n" +
                                        "$" + message.getBytes(StandardCharsets.UTF_8).length + "\r\n" +
                                        message + "\r\n";

                        byte[] responseBytes = response.getBytes(StandardCharsets.UTF_8);

                        for (OutputStream client : clients) {
                            synchronized (client) {
                                client.write(responseBytes);
                                client.flush();
                            }
                        }
                    }

                    // Respond to the publisher
                    outputStream.write(
                            (":" + count + "\r\n").getBytes(StandardCharsets.UTF_8)
                    );
                    outputStream.flush();

                    break;
                }

                case "UNSUBSCRIBE": {

                    String channel = args.get(1);

                    DataSignatures.unsubscribe(outputStream, channel);

                    int count = DataSignatures.clientSubscriptions
                            .getOrDefault(outputStream, Set.of())
                            .size();

                    String response =
                            "*3\r\n" +
                                    "$11\r\nunsubscribe\r\n" +
                                    "$" + channel.getBytes(StandardCharsets.UTF_8).length + "\r\n" +
                                    channel + "\r\n" +
                                    ":" + count + "\r\n";

                    outputStream.write(response.getBytes(StandardCharsets.UTF_8));
                    outputStream.flush();

                    break;
                }

                case "ZADD": {
                    String key = args.get(1);
                    double score = Double.parseDouble(args.get(2));
                    String member = args.get(3);

                    SortedSetEntries sortedSet =
                            DataSignatures.sortedSets.computeIfAbsent(
                                    key, k -> new SortedSetEntries()
                            );

                    int added = sortedSet.add(score, member);

                    outputStream.write(
                            (":" + added + "\r\n")
                                    .getBytes(StandardCharsets.UTF_8)
                    );

                    break;
                }

                case "ZRANK": {
                    String key = args.get(1);
                    String member = args.get(2);

                    SortedSetEntries sortedSet =
                            DataSignatures.sortedSets.get(key);

                    Integer rank = sortedSet == null
                            ? null
                            : sortedSet.rank(member);

                    if (rank == null) {
                        outputStream.write("$-1\r\n".getBytes(StandardCharsets.UTF_8));
                    } else {
                        outputStream.write(
                                (":" + rank + "\r\n")
                                        .getBytes(StandardCharsets.UTF_8)
                        );
                    }

                    break;
                }

                case "ZRANGE": {
                    String key = args.get(1);
                    int start = Integer.parseInt(args.get(2));
                    int stop = Integer.parseInt(args.get(3));

                    SortedSetEntries sortedSet =
                            DataSignatures.sortedSets.get(key);

                    List<String> result = sortedSet == null
                            ? List.of()
                            : sortedSet.range(start, stop);

                    StringBuilder response = new StringBuilder();

                    response.append("*").append(result.size()).append("\r\n");

                    for (String member : result) {
                        response.append("$")
                                .append(member.getBytes(StandardCharsets.UTF_8).length)
                                .append("\r\n")
                                .append(member)
                                .append("\r\n");
                    }

                    outputStream.write(
                            response.toString().getBytes(StandardCharsets.UTF_8)
                    );

                    break;
                }
                case "ZCARD": {
                    String key = args.get(1);

                    SortedSetEntries sortedSet =
                            DataSignatures.sortedSets.get(key);

                    int size = sortedSet == null ? 0 : sortedSet.size();

                    outputStream.write(
                            (":" + size + "\r\n")
                                    .getBytes(StandardCharsets.UTF_8)
                    );

                    break;
                }
                case "ZSCORE": {
                    String key = args.get(1);
                    String member = args.get(2);

                    SortedSetEntries sortedSet =
                            DataSignatures.sortedSets.get(key);

                    Double score = sortedSet == null
                            ? null
                            : sortedSet.getScore(member);

                    if (score == null) {
                        outputStream.write(
                                "$-1\r\n".getBytes(StandardCharsets.UTF_8)
                        );
                    } else {
                        String value = String.valueOf(score);

                        outputStream.write(
                                ("$" + value.getBytes(StandardCharsets.UTF_8).length
                                        + "\r\n" + value + "\r\n")
                                        .getBytes(StandardCharsets.UTF_8)
                        );
                    }

                    break;
                }
                case "ZREM": {
                    String key = args.get(1);

                    SortedSetEntries sortedSet =
                            DataSignatures.sortedSets.get(key);

                    int removed = 0;

                    if (sortedSet != null) {
                        for (int i = 2; i < args.size(); i++) {
                            if (sortedSet.remove(args.get(i))) {
                                removed++;
                            }
                        }
                    }

                    outputStream.write(
                            (":" + removed + "\r\n")
                                    .getBytes(StandardCharsets.UTF_8)
                    );

                    break;
                }

                case "SETBIT": {
                    String key = args.get(1);
                    long offset = Long.parseLong(args.get(2));
                    int value = Integer.parseInt(args.get(3));

                    if (offset < 0 || value < 0 || value > 1) {
                        outputStream.write("-ERR invalid bit offset or value\r\n".getBytes());
                        break;
                    }

                    if (offset >= (512L * 1024 * 1024 * 8)) {
                        outputStream.write("-ERR bit offset is not an integer or out of range\r\n".getBytes());
                        break;
                    }

                    String current = DataSignatures.cache.getOrDefault(key, "");

                    byte[] data = current.getBytes(StandardCharsets.ISO_8859_1);

                    int byteIndex = (int) (offset / 8);
                    int bitIndex = 7 - (int) (offset % 8);

                    if (data.length <= byteIndex) {
                        data = Arrays.copyOf(data, byteIndex + 1);
                    }

                    int mask = 1 << bitIndex;

                    int oldBit = (data[byteIndex] & mask) == 0 ? 0 : 1;

                    if (value == 1) {
                        data[byteIndex] = (byte) (data[byteIndex] | mask);
                    } else {
                        data[byteIndex] = (byte) (data[byteIndex] & ~mask);
                    }

                    DataSignatures.cache.put(
                            key,
                            new String(data, StandardCharsets.ISO_8859_1)
                    );

                    outputStream.write((":" + oldBit + "\r\n").getBytes());

                    break;
                }

                case "GETBIT": {
                    String key = args.get(1);
                    long offset = Long.parseLong(args.get(2));

                    if (offset < 0) {
                        outputStream.write("-ERR bit offset is not an integer or out of range\r\n".getBytes());
                        break;
                    }

                    String current = DataSignatures.cache.get(key);

                    if (current == null || offset >= (long) current.length() * 8) {
                        outputStream.write(":0\r\n".getBytes());
                        break;
                    }

                    byte[] data = current.getBytes(StandardCharsets.ISO_8859_1);

                    int byteIndex = (int) (offset / 8);
                    int bitIndex = 7 - (int) (offset % 8);

                    int mask = 1 << bitIndex;

                    int bit = (data[byteIndex] & mask) == 0 ? 0 : 1;

                    outputStream.write((":" + bit + "\r\n").getBytes());

                    break;
                }

                case "STRLEN": {
                    String key = args.get(1);

                    String value = DataSignatures.cache.get(key);

                    if (value == null) {
                        outputStream.write(":0\r\n".getBytes());
                        break;
                    }

                    int length = value.getBytes(StandardCharsets.ISO_8859_1).length;

                    outputStream.write((":" + length + "\r\n").getBytes());

                    break;
                }
                case "BITCOUNT": {
                    String key = args.get(1);

                    String value = DataSignatures.cache.get(key);

                    if (value == null) {
                        outputStream.write(":0\r\n".getBytes());
                        break;
                    }

                    byte[] data = value.getBytes(StandardCharsets.ISO_8859_1);

                    int start = 0;
                    int end = data.length - 1;

                    if (args.size() >= 4) {
                        start = Integer.parseInt(args.get(2));
                        end = Integer.parseInt(args.get(3));

                        // Support negative indexes
                        if (start < 0) {
                            start = data.length + start;
                        }

                        if (end < 0) {
                            end = data.length + end;
                        }

                        start = Math.max(start, 0);
                        end = Math.min(end, data.length - 1);
                    }

                    long count = 0;

                    for (int i = start; i <= end; i++) {
                        count += Integer.bitCount(data[i] & 0xFF);
                    }

                    outputStream.write((":" + count + "\r\n").getBytes());

                    break;
                }

                case "BITOP": {
                    String operation = args.get(1).toUpperCase();
                    String destKey = args.get(2);

                    List<byte[]> sources = new ArrayList<>();

                    for (int i = 3; i < args.size(); i++) {
                        String value = DataSignatures.cache.get(args.get(i));

                        sources.add(
                                value == null
                                        ? new byte[0]
                                        : value.getBytes(StandardCharsets.ISO_8859_1)
                        );
                    }

                    int maxLength = 0;

                    for (byte[] source : sources) {
                        maxLength = Math.max(maxLength, source.length);
                    }

                    byte[] result = new byte[maxLength];

                    for (int i = 0; i < maxLength; i++) {

                        int value = operation.equals("AND") ? 255 : 0;

                        for (byte[] source : sources) {
                            int current = i < source.length
                                    ? source[i] & 0xFF
                                    : 0;

                            if (operation.equals("AND")) {
                                value &= current;
                            } else {
                                value |= current;
                            }
                        }

                        result[i] = (byte) value;
                    }

                    DataSignatures.cache.put(
                            destKey,
                            new String(result, StandardCharsets.ISO_8859_1)
                    );

                    outputStream.write((":" + result.length + "\r\n").getBytes());

                    break;
                }
                case "GEOADD": {
                    String key = args.get(1);



                    int added = 0;
                    boolean invalid = false;

                    // First pass: validate all coordinates before modifying the sorted set.
                    for (int i = 2; i < args.size(); i += 3) {
                        double longitude = Double.parseDouble(args.get(i));
                        double latitude = Double.parseDouble(args.get(i + 1));

                        if (!Double.isFinite(longitude) || !Double.isFinite(latitude)
                                || longitude < -180 || longitude > 180
                                || latitude < -85.05112878 || latitude > 85.05112878) {

                            outputStream.write(
                                    "-ERR invalid longitude,latitude pair\r\n".getBytes()
                            );

                            invalid = true;
                            break;
                        }
                    }

                    if (invalid) {
                        break;
                    }
                    SortedSetEntries sortedSet =
                            DataSignatures.sortedSets.computeIfAbsent(
                                    key, k -> new SortedSetEntries()
                            );

                    // Second pass: calculate geohash and add members.
                    for (int i = 2; i < args.size(); i += 3) {
                        double longitude = Double.parseDouble(args.get(i));
                        double latitude = Double.parseDouble(args.get(i + 1));
                        String member = args.get(i + 2);

                        double minLon = -180.0;
                        double maxLon = 180.0;
                        double minLat = -85.05112878;
                        double maxLat = 85.05112878;

                        long hash = 0;

                        for (int j = 0; j < 26; j++) {
                            double midLon = (minLon + maxLon) / 2;

                            hash <<= 1;

                            if (longitude >= midLon) {
                                hash |= 1;
                                minLon = midLon;
                            } else {
                                maxLon = midLon;
                            }

                            double midLat = (minLat + maxLat) / 2;

                            hash <<= 1;

                            if (latitude >= midLat) {
                                hash |= 1;
                                minLat = midLat;
                            } else {
                                maxLat = midLat;
                            }
                        }

                        added += sortedSet.addGeo(
                                (double) hash,
                                member,
                                longitude,
                                latitude
                        );
                    }

                    outputStream.write(
                            (":" + added + "\r\n").getBytes()
                    );

                    break;
                }

                case "GEOPOS": {
                    String key = args.get(1);

                    SortedSetEntries sortedSet = DataSignatures.sortedSets.get(key);

                    StringBuilder response = new StringBuilder("*" + (args.size() - 2) + "\r\n");

                    for (int i = 2; i < args.size(); i++) {
                        String member = args.get(i);

                        if (sortedSet == null) {
                            response.append("*-1\r\n");
                            continue;
                        }

                        SetEntry entry = sortedSet.getEntry(member);

                        if (entry == null) {
                            response.append("*-1\r\n");
                            continue;
                        }

                        long hash = (long) entry.score();

                        double minLon = -180.0;
                        double maxLon = 180.0;

                        double minLat = -85.05112878;
                        double maxLat = 85.05112878;

                        for (int j = 0; j < 26; j++) {

                            double midLon = (minLon + maxLon) / 2;

                            if ((hash & (1L << (51 - 2 * j))) != 0) {
                                minLon = midLon;
                            } else {
                                maxLon = midLon;
                            }

                            double midLat = (minLat + maxLat) / 2;

                            if ((hash & (1L << (50 - 2 * j))) != 0) {
                                minLat = midLat;
                            } else {
                                maxLat = midLat;
                            }
                        }

                        double longitude = (minLon + maxLon) / 2;
                        double latitude = (minLat + maxLat) / 2;

                        String lon = String.valueOf(longitude);
                        String lat = String.valueOf(latitude);

                        response.append("*2\r\n");

                        response.append("$")
                                .append(lon.length())
                                .append("\r\n")
                                .append(lon)
                                .append("\r\n");

                        response.append("$")
                                .append(lat.length())
                                .append("\r\n")
                                .append(lat)
                                .append("\r\n");
                    }

                    outputStream.write(response.toString().getBytes());
                    break;
                }

                case "GEODIST": {
                    String key = args.get(1);
                    String member1 = args.get(2);
                    String member2 = args.get(3);

                    SortedSetEntries sortedSet = DataSignatures.sortedSets.get(key);

                    if (sortedSet == null) {
                        outputStream.write("$-1\r\n".getBytes());
                        break;
                    }

                    SetEntry entry1 = sortedSet.getEntry(member1);
                    SetEntry entry2 = sortedSet.getEntry(member2);

                    if (entry1 == null || entry2 == null) {
                        outputStream.write("$-1\r\n".getBytes());
                        break;
                    }

                    // Decode first member's geohash.
                    double minLon1 = -180.0, maxLon1 = 180.0;
                    double minLat1 = -85.05112878, maxLat1 = 85.05112878;

                    long hash1 = (long) entry1.score();

                    for (int j = 0; j < 26; j++) {
                        double midLon = (minLon1 + maxLon1) / 2;

                        if ((hash1 & (1L << (51 - 2 * j))) != 0)
                            minLon1 = midLon;
                        else
                            maxLon1 = midLon;

                        double midLat = (minLat1 + maxLat1) / 2;

                        if ((hash1 & (1L << (50 - 2 * j))) != 0)
                            minLat1 = midLat;
                        else
                            maxLat1 = midLat;
                    }

                    double lon1 = Math.toRadians((minLon1 + maxLon1) / 2);
                    double lat1 = Math.toRadians((minLat1 + maxLat1) / 2);

                    // Decode second member's geohash.
                    double minLon2 = -180.0, maxLon2 = 180.0;
                    double minLat2 = -85.05112878, maxLat2 = 85.05112878;

                    long hash2 = (long) entry2.score();

                    for (int j = 0; j < 26; j++) {
                        double midLon = (minLon2 + maxLon2) / 2;

                        if ((hash2 & (1L << (51 - 2 * j))) != 0)
                            minLon2 = midLon;
                        else
                            maxLon2 = midLon;

                        double midLat = (minLat2 + maxLat2) / 2;

                        if ((hash2 & (1L << (50 - 2 * j))) != 0)
                            minLat2 = midLat;
                        else
                            maxLat2 = midLat;
                    }

                    double lon2 = Math.toRadians((minLon2 + maxLon2) / 2);
                    double lat2 = Math.toRadians((minLat2 + maxLat2) / 2);

                    // Haversine calculation.
                    double dLat = lat2 - lat1;
                    double dLon = lon2 - lon1;

                    double a = Math.pow(Math.sin(dLat / 2), 2)
                            + Math.cos(lat1) * Math.cos(lat2)
                            * Math.pow(Math.sin(dLon / 2), 2);

                    double c = 2 * Math.atan2(Math.sqrt(a), Math.sqrt(1 - a));

                    double distance = 6372797.560856 * c;

                    String result = BigDecimal.valueOf(distance).toPlainString();

                    outputStream.write(
                            ("$" + result.length() + "\r\n" + result + "\r\n").getBytes()
                    );

                    break;
                }

                case "GEOSEARCH": {
                    String key = args.get(1);

                    double longitude = Double.parseDouble(args.get(3));
                    double latitude = Double.parseDouble(args.get(4));

                    double radius = Double.parseDouble(args.get(6));
                    String unit = args.get(7).toLowerCase();

                    // Convert radius into meters.
                    switch (unit) {
                        case "km":
                            radius *= 1000;
                            break;
                        case "mi":
                            radius *= 1609.344;
                            break;
                        case "ft":
                            radius *= 0.3048;
                            break;
                    }

                    SortedSetEntries sortedSet = DataSignatures.sortedSets.get(key);

                    if (sortedSet == null) {
                        outputStream.write("*0\r\n".getBytes());
                        break;
                    }

                    List<String> members = new ArrayList<>();

                    double lat1 = Math.toRadians(latitude);
                    double lon1 = Math.toRadians(longitude);

                    for (SetEntry entry : sortedSet.SearchbyScore) {

                        if (entry.longitude() == null || entry.latitude() == null) {
                            continue;
                        }

                        double lat2 = Math.toRadians(entry.latitude());
                        double lon2 = Math.toRadians(entry.longitude());

                        double dLat = lat2 - lat1;
                        double dLon = lon2 - lon1;

                        double a = Math.pow(Math.sin(dLat / 2), 2)
                                + Math.cos(lat1) * Math.cos(lat2)
                                * Math.pow(Math.sin(dLon / 2), 2);

                        double c = 2 * Math.atan2(
                                Math.sqrt(a),
                                Math.sqrt(1 - a)
                        );

                        double distance = 6372797.560856 * c;

                        if (distance <= radius) {
                            members.add(entry.member());
                        }
                    }

                    StringBuilder response =
                            new StringBuilder("*" + members.size() + "\r\n");

                    for (String member : members) {
                        response.append("$")
                                .append(member.getBytes().length)
                                .append("\r\n")
                                .append(member)
                                .append("\r\n");
                    }

                    outputStream.write(response.toString().getBytes());

                    break;
                }
                case "ACL": {

                    String subcommand = args.get(1).toUpperCase();

                    switch (subcommand) {

                        case "WHOAMI": {
                            String username = connection.getAuthenticatedUser();

                            outputStream.write(
                                    ("$" + username.length() + "\r\n"
                                            + username + "\r\n").getBytes()
                            );
                            break;
                        }

                        case "SETUSER": {

                            String username = args.get(2);

                            ACLUser user = DataSignatures.users.computeIfAbsent(
                                    username, k -> new ACLUser()
                            );

                            for (int i = 3; i < args.size(); i++) {

                                String rule = args.get(i);

                                if (rule.equalsIgnoreCase("on")) {
                                    user.enabled = true;
                                }

                                else if (rule.equalsIgnoreCase("off")) {
                                    user.enabled = false;
                                }

                                else if (rule.equalsIgnoreCase("nopass")) {
                                    user.nopass = true;
                                    user.passwords.clear();
                                }

                                else if (rule.equalsIgnoreCase("resetpass")) {
                                    user.nopass = false;
                                    user.passwords.clear();
                                }

                                else if (rule.equalsIgnoreCase("+@all")) {
                                    user.allowedCommands.add("@all");
                                }

                                else if (rule.equalsIgnoreCase("-@all")) {
                                    user.allowedCommands.clear();
                                }

                                else if (rule.startsWith("+")) {
                                    user.allowedCommands.add(rule.substring(1).toUpperCase());
                                }

                                else if (rule.startsWith("-")) {
                                    user.allowedCommands.remove(rule.substring(1).toUpperCase());
                                }

                                else if (rule.startsWith(">")) {
                                    user.nopass = false;
                                    user.passwords.add(rule.substring(1));
                                }

                                else if (rule.startsWith("<")) {
                                    user.passwords.remove(rule.substring(1));
                                }

                                else if (rule.startsWith("~")) {
                                    user.allowedKeys.add(rule.substring(1));
                                }
                            }

                            outputStream.write("+OK\r\n".getBytes());
                            break;
                        }


                        case "GETUSER": {
                            String username = args.get(2);

                            ACLUser user = DataSignatures.users.get(username);

                            if (user == null) {
                                outputStream.write("$-1\r\n".getBytes());
                                break;
                            }

                            StringBuilder response = new StringBuilder("*12\r\n");

                            // flags
                            response.append("$5\r\nflags\r\n");

                            List<String> flags = new ArrayList<>();

                            flags.add(user.enabled ? "on" : "off");

                            if (user.nopass) {
                                flags.add("nopass");
                            }

                            response.append("*").append(flags.size()).append("\r\n");

                            for (String flag : flags) {
                                response.append("$").append(flag.length())
                                        .append("\r\n")
                                        .append(flag)
                                        .append("\r\n");
                            }

                            // passwords
                            response.append("$9\r\npasswords\r\n");
                            response.append("*").append(user.passwords.size()).append("\r\n");

                            for (String password : user.passwords) {
                                response.append("$").append(password.length())
                                        .append("\r\n").append(password).append("\r\n");
                            }

                            // commands
                            response.append("$8\r\ncommands\r\n");
                            String commands = user.allowedCommands.contains("@all")
                                    ? "+@all"
                                    : String.join(" ", user.allowedCommands);

                            response.append("$").append(commands.length())
                                    .append("\r\n").append(commands).append("\r\n");

                            // keys
                            response.append("$4\r\nkeys\r\n");
                            String keys = user.allowedKeys.isEmpty()
                                    ? ""
                                    : String.join(" ", user.allowedKeys);

                            response.append("$").append(keys.length())
                                    .append("\r\n").append(keys).append("\r\n");

                            // channels
                            response.append("$8\r\nchannels\r\n");
                            response.append("$2\r\n&*\r\n");

                            // selectors
                            response.append("$9\r\nselectors\r\n");
                            response.append("*0\r\n");

                            outputStream.write(response.toString().getBytes());
                            break;
                        }
                    }

                    break;
                }
            }
        }

        outputStream.flush();
    }
}