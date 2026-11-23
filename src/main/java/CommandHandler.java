import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

public class CommandHandler {
    public static void handle(List<String> args, OutputStream outputStream, boolean[] inTransaction, List<List<String>> transactionQueue, Map<String, Long> watchedKeys) throws IOException, InterruptedException {
        String command = args.getFirst().toUpperCase(), header;
        final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(1);

        if (inTransaction[0] && !command.equals("EXEC") && !command.equals("DISCARD") && !command.equals("MULTI") && !command.equals("WATCH") && !command.equals("UNWATCH")) {
            transactionQueue.add(new ArrayList<>(args));
            String response = "+QUEUED\r\n";
            outputStream.write(response.getBytes(StandardCharsets.UTF_8));
        } else {
            switch (command) {
                case "PING":
                    outputStream.write("+PONG\r\n".getBytes(StandardCharsets.UTF_8));
                    break;

                case "REPLCONF": {
                    outputStream.write("+OK\r\n".getBytes(StandardCharsets.UTF_8));
                    break;
                }

                case "PSYNC": {
                    String response = "+FULLRESYNC 8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb 0\r\n";
                    outputStream.write(response.getBytes(StandardCharsets.UTF_8));
                    byte[] emptyRDB = Base64.getDecoder().decode(
                            "UkVESVMwMDEx+glyZWRpcy12ZXIFNy4yLjD6CnJlZGlzLWJpdHPAQPoFY3RpbWXCbQi8ZfoIdXNlZC1tZW3CsMQQAPoIYW9mLWJhc2XAAP/wbjv+wP9aog=="
                    );
                    outputStream.write(
                            ("$" + emptyRDB.length + "\r\n")
                                    .getBytes(StandardCharsets.UTF_8)
                    );
                    outputStream.write(emptyRDB);
                    ReplicationManager.addReplica(outputStream);
                    break;
                }

                case "ECHO":
                    byte[] message = args.get(1).getBytes();
                    header = "$" + message.length + "\r\n";
                    outputStream.write(header.getBytes());
                    outputStream.write(message);
                    outputStream.write("\r\n".getBytes());
                    break;

                case "SET":
                    DataSignatures.cache.put(args.get(1), args.get(2));
                    DataSignatures.markModified(args.get(1));
                    if (args.size() == 5) {
                        String expiryType = args.get(3).toUpperCase();
                        long ttl = Long.parseLong(args.get(4));
                        if (expiryType.equals("EX")) ttl *= 1000;
                        scheduler.schedule(() -> DataSignatures.cache.remove(args.get(1)), ttl, TimeUnit.MILLISECONDS);
                    }
                    if (!ServerConfig.isReplica) {
                        ReplicationManager.propagateCommand(args);
                    }
                    outputStream.write("+OK\r\n".getBytes(StandardCharsets.UTF_8));
                    break;

                case "GET": {
                    String value = DataSignatures.cache.get(args.get(1));
                    if (value == null) outputStream.write("$-1\r\n".getBytes());
                    else {
                        byte[] data = value.getBytes();
                        outputStream.write(("$" + data.length + "\r\n").getBytes());
                        outputStream.write(data);
                        outputStream.write("\r\n".getBytes());
                    }
                    break;
                }

                case "RPUSH": {
                    List<String> list = DataSignatures.listKeys.computeIfAbsent(args.get(1), k -> new ArrayList<>());
                    int size;
                    synchronized (list) {
                        for (int i = 2; i < args.size(); i++) list.add(args.get(i));
                        DataSignatures.markModified(args.get(1));
                        list.notifyAll();
                        size = list.size();
                    }
                    outputStream.write((":" + size + "\r\n").getBytes());
                    break;
                }

                case "LPUSH": {
                    List<String> list = DataSignatures.listKeys.computeIfAbsent(args.get(1), k -> new ArrayList<>());
                    int size;
                    synchronized (list) {
                        for (int i = 2; i < args.size(); i++) list.addFirst(args.get(i));
                        DataSignatures.markModified(args.get(1));
                        list.notifyAll();
                        size = list.size();
                    }
                    outputStream.write((":" + size + "\r\n").getBytes());
                    break;
                }

                case "LLEN": {
                    List<String> list = DataSignatures.listKeys.get(args.get(1));
                    int size = 0;
                    if (list != null) synchronized (list) {
                        size = list.size();
                    }
                    outputStream.write((":" + size + "\r\n").getBytes(StandardCharsets.UTF_8));
                    break;
                }

                case "LRANGE": {
                    List<String> list = DataSignatures.listKeys.get(args.get(1));
                    List<String> result = new ArrayList<>();
                    if (list != null) synchronized (list) {
                        int size = list.size();
                        int start = Integer.parseInt(args.get(2)), stop = Integer.parseInt(args.get(3));
                        if (start < 0) start += size;
                        if (stop < 0) stop += size;
                        start = Math.max(0, start);
                        stop = Math.min(size - 1, stop);
                        if (start < size && start <= stop)
                            for (int i = start; i <= stop; i++) result.add(list.get(i));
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
                    if (list == null) response = args.size() == 2 ? "$-1\r\n" : "*0\r\n";
                    else synchronized (list) {
                        if (list.isEmpty()) response = args.size() == 2 ? "$-1\r\n" : "*0\r\n";
                        else if (args.size() == 2) {
                            String element = list.removeFirst();
                            DataSignatures.markModified(args.get(1));
                            byte[] bytes = element.getBytes(StandardCharsets.UTF_8);
                            response = "$" + bytes.length + "\r\n" + element + "\r\n";
                        } else {
                            int count = Integer.parseInt(args.get(2));
                            int removeCount = Math.min(count, list.size());
                            List<String> removed = new ArrayList<>();
                            for (int i = 0; i < removeCount; i++) removed.add(list.removeFirst());
                            if (removeCount > 0) DataSignatures.markModified(args.get(1));
                            StringBuilder sb = new StringBuilder("*").append(removed.size()).append("\r\n");
                            for (String element : removed) {
                                byte[] bytes = element.getBytes(StandardCharsets.UTF_8);
                                sb.append("$").append(bytes.length).append("\r\n").append(element).append("\r\n");
                            }
                            response = sb.toString();
                        }
                    }
                    outputStream.write(response.getBytes(StandardCharsets.UTF_8));
                    break;
                }

                case "BLPOP": {
                    double timeout = Double.parseDouble(args.get(2));
                    List<String> list = DataSignatures.listKeys.computeIfAbsent(args.get(1), k -> new ArrayList<>());
                    StringBuilder response = new StringBuilder();
                    synchronized (list) {
                        long timeoutNanos = (long) (timeout * 1_000_000_000L);
                        long deadline = System.nanoTime() + timeoutNanos;
                        while (list.isEmpty()) {
                            if (timeout == 0) list.wait();
                            else {
                                long remaining = deadline - System.nanoTime();
                                if (remaining <= 0) break;
                                list.wait(remaining / 1_000_000, (int) (remaining % 1_000_000));
                            }
                        }
                        if (list.isEmpty()) response.append("*-1\r\n");
                        else {
                            String element = list.removeFirst();
                            DataSignatures.markModified(args.get(1));
                            response.append("*2\r\n");
                            response.append("$").append(args.get(1).getBytes(StandardCharsets.UTF_8).length)
                                    .append("\r\n").append(args.get(1)).append("\r\n");
                            byte[] bytes = element.getBytes(StandardCharsets.UTF_8);
                            response.append("$").append(bytes.length).append("\r\n").append(element).append("\r\n");
                        }
                    }
                    outputStream.write(response.toString().getBytes(StandardCharsets.UTF_8));
                    break;
                }

                case "TYPE": {
                    String response;
                    String key = args.get(1);
                    if (DataSignatures.cache.containsKey(key)) response = "+string\r\n";
                    else if (DataSignatures.listKeys.containsKey(key)) response = "+list\r\n";
                    else if (DataSignatures.streams.containsKey(key)) response = "+stream\r\n";
                    else response = "+none\r\n";
                    outputStream.write(response.getBytes(StandardCharsets.UTF_8));
                    break;
                }

                case "XADD": {
                    String key = args.get(1);
                    String id = args.get(2);
                    Map<String, String> fields = new LinkedHashMap<>();
                    String response;
                    for (int i = 3; i < args.size(); i += 2) fields.put(args.get(i), args.get(i + 1));
                    List<StreamEntry> stream = DataSignatures.streams.computeIfAbsent(key, k -> new ArrayList<>());
                    synchronized (stream) {
                        String[] last = stream.isEmpty() ? null : stream.getLast().id().split("-");
                        long lastTime = last == null ? -1 : Long.parseLong(last[0]);
                        long lastSeq = last == null ? -1 : Long.parseLong(last[1]);
                        if (id.equals("*") || id.endsWith("-*")) {
                            long timestamp = id.equals("*") ? System.currentTimeMillis()
                                    : Long.parseLong(id.substring(0, id.length() - 2));
                            if (timestamp < lastTime) {
                                response = "-ERR The ID specified in XADD is equal or smaller than the target stream top item\r\n";
                                outputStream.write(response.getBytes());
                                break;
                            }
                            long sequence = timestamp == 0 ? 1 : 0;
                            if (timestamp == lastTime) sequence = lastSeq + 1;
                            id = timestamp + "-" + sequence;
                        }
                        String[] parts = id.split("-");
                        long time = Long.parseLong(parts[0]);
                        long seq = Long.parseLong(parts[1]);
                        if (time == 0 && seq == 0) {
                            response = "-ERR The ID specified in XADD must be greater than 0-0\r\n";
                            outputStream.write(response.getBytes());
                            break;
                        }
                        if (last != null && (time < lastTime || (time == lastTime && seq <= lastSeq))) {
                            response = "-ERR The ID specified in XADD is equal or smaller than the target stream top item\r\n";
                            outputStream.write(response.getBytes());
                            break;
                        }
                        stream.add(new StreamEntry(id, fields));
                        DataSignatures.markModified(key);
                        stream.notifyAll();
                    }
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
                    if (stream == null) matches = List.of();
                    else
                        synchronized (stream) {
                            matches = stream.stream()
                                    .filter(e -> (start.equals("-") || comparator.compare(e.id(), start) >= 0)
                                            && (end.equals("+") || comparator.compare(e.id(), end) <= 0))
                                    .toList();
                        }
                    StringBuilder result = new StringBuilder("*" + matches.size() + "\r\n");
                    for (StreamEntry e : matches) {
                        result.append("*2\r\n$").append(e.id().length()).append("\r\n")
                                .append(e.id()).append("\r\n*").append(e.fields().size() * 2).append("\r\n");
                        e.fields().forEach((field, value) -> result.append("$").append(field.length())
                                .append("\r\n").append(field).append("\r\n$")
                                .append(value.length()).append("\r\n").append(value).append("\r\n"));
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
                                if (s == null) continue;
                                synchronized (s) {
                                    List<StreamEntry> m = s.stream()
                                            .filter(e -> cmp.compare(e.id(), id) > 0).toList();
                                    if (!m.isEmpty()) found.put(key, m);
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
                                    r.append("*2\r\n$").append(e.id().length()).append("\r\n")
                                            .append(e.id()).append("\r\n*").append(e.fields().size() * 2).append("\r\n");
                                    e.fields().forEach((f, v) ->
                                            r.append("$").append(f.length()).append("\r\n").append(f)
                                                    .append("\r\n$").append(v.length()).append("\r\n").append(v).append("\r\n")
                                    );
                                });
                            });
                            outputStream.write(r.toString().getBytes());
                            break;
                        }

                        case "BLOCK": {
                            Comparator<String> comparator = (a, b) -> {
                                String[] x = a.split("-");
                                String[] y = b.split("-");
                                int first = Long.compare(Long.parseLong(x[0]), Long.parseLong(y[0]));
                                return first != 0 ? first : Long.compare(Long.parseLong(x[1]), Long.parseLong(y[1]));
                            };
                            long timeout = Long.parseLong(args.get(2));
                            String key = args.get(4);
                            String startId = args.get(5);
                            List<StreamEntry> stream = DataSignatures.streams.computeIfAbsent(key, k -> new ArrayList<>());
                            long startTime = System.nanoTime();

                            if (startId.equals("$")) {
                                synchronized (stream) {
                                    if (!stream.isEmpty()) startId = stream.getLast().id();
                                    else startId = "0-0";
                                }
                            }
                            String lastId = startId;
                            synchronized (stream) {
                                while (true) {
                                    List<StreamEntry> result = stream.stream()
                                            .filter(e -> comparator.compare(e.id(), lastId) > 0)
                                            .toList();
                                    if (!result.isEmpty()) {
                                        StringBuilder response = new StringBuilder();
                                        response.append("*1\r\n");
                                        response.append("*2\r\n");
                                        response.append("$").append(key.length()).append("\r\n");
                                        response.append(key).append("\r\n");
                                        response.append("*").append(result.size()).append("\r\n");
                                        for (StreamEntry e : result) {
                                            response.append("*2\r\n");
                                            response.append("$").append(e.id().length()).append("\r\n");
                                            response.append(e.id()).append("\r\n");
                                            response.append("*").append(e.fields().size() * 2).append("\r\n");
                                            for (var field : e.fields().entrySet()) {
                                                response.append("$").append(field.getKey().length()).append("\r\n");
                                                response.append(field.getKey()).append("\r\n");
                                                response.append("$").append(field.getValue().length()).append("\r\n");
                                                response.append(field.getValue()).append("\r\n");
                                            }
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
                                        if (timeout == 0) stream.wait();
                                        else stream.wait(remaining);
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
                        outputStream.write((":" + val + "\r\n").getBytes());
                    } catch (NumberFormatException | ArithmeticException e) {
                        outputStream.write("-ERR value is not an integer or out of range\r\n".getBytes());
                    }
                    outputStream.flush();
                    break;
                }

                case "MULTI": {
                    inTransaction[0] = true;
                    transactionQueue.clear();
                    String response = "+OK\r\n";
                    outputStream.write(response.getBytes());
                    break;
                }

                case "EXEC": {
                    if (!inTransaction[0]) {
                        outputStream.write("-ERR EXEC without MULTI\r\n".getBytes());
                        break;
                    }
                    boolean modified = false;
                    for (var entry : watchedKeys.entrySet()) {
                        long currentVersion = DataSignatures.keyVersions.getOrDefault(entry.getKey(), 0L);
                        if (currentVersion != entry.getValue()) {
                            modified = true;
                            break;
                        }
                    }
                    if (modified) outputStream.write("*-1\r\n".getBytes());
                    else {
                        ByteArrayOutputStream temp = new ByteArrayOutputStream();
                        for (List<String> cmd : transactionQueue)
                            handle(cmd, temp, new boolean[]{false}, new ArrayList<>(), watchedKeys);
                        outputStream.write(("*" + transactionQueue.size() + "\r\n").getBytes());
                        outputStream.write(temp.toByteArray());
                    }
                    transactionQueue.clear();
                    watchedKeys.clear();
                    inTransaction[0] = false;
                    break;
                }

                case "DISCARD": {
                    String response;
                    if (!inTransaction[0]) {
                        response = "-ERR DISCARD without MULTI\r\n";
                        outputStream.write(response.getBytes());
                        break;
                    }
                    transactionQueue.clear();
                    watchedKeys.clear();
                    inTransaction[0] = false;
                    response = "+OK\r\n";
                    outputStream.write(response.getBytes());
                    break;
                }

                case "WATCH": {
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
                }
                case "UNWATCH": {
                    watchedKeys.clear();
                    outputStream.write("+OK\r\n".getBytes());
                    break;
                }
                case "INFO": {
                    String info;
                    if (args.contains("replication")) {
                        String role = ServerConfig.isReplica ? "slave" : "master";

                        info = "# Replication\r\n" +
                                "role:" + role + "\r\n" +
                                "connected_slaves:0\r\n" +
                                "master_replid:8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb\r\n" +
                                "master_repl_offset:0\r\n";
                    } else {
                        info = "";
                    }
                    byte[] bytes = info.getBytes(StandardCharsets.UTF_8);
                    outputStream.write(("$" + bytes.length + "\r\n").getBytes(StandardCharsets.UTF_8));
                    outputStream.write(bytes);
                    outputStream.write("\r\n".getBytes(StandardCharsets.UTF_8));
                    break;
                }
            }
        }
        outputStream.flush();
    }
}