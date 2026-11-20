import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

public class CommandHandler {
    public static void handle(List<String> args, OutputStream outputStream) throws IOException, InterruptedException {
        String command = args.getFirst().toUpperCase(), header, response;
        final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(1);

        switch (command) {
            case "PING":
                outputStream.write("+PONG\r\n".getBytes(StandardCharsets.UTF_8));
                break;

            case "ECHO":
                byte[] message = args.get(1).getBytes();
                header = "$" + message.length + "\r\n";
                outputStream.write(header.getBytes());
                outputStream.write(message);
                outputStream.write("\r\n".getBytes());
                break;

            case "SET":
                DataSignatures.cache.put(args.get(1), args.get(2));
                if (args.size() == 5) {
                    String expiryType = args.get(3).toUpperCase();
                    long ttl = Long.parseLong(args.get(4));
                    if (expiryType.equals("EX")) ttl *= 1000;
                    scheduler.schedule(() -> DataSignatures.cache.remove(args.get(1)), ttl, TimeUnit.MILLISECONDS);
                }
                outputStream.write("+OK\r\n".getBytes(StandardCharsets.UTF_8));
                break;

            case "GET":
                String value = DataSignatures.cache.get(args.get(1));
                if (value == null) outputStream.write("$-1\r\n".getBytes());
                else {
                    byte[] data = value.getBytes();
                    outputStream.write(("$" + data.length + "\r\n").getBytes());
                    outputStream.write(data);
                    outputStream.write("\r\n".getBytes());
                }
                break;

            case "RPUSH": {
                List<String> list = DataSignatures.listKeys.computeIfAbsent(args.get(1), k -> new ArrayList<>());
                int size;
                synchronized (list) {
                    for (int i = 2; i < args.size(); i++) list.add(args.get(i));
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

                if (list == null) response = args.size() == 2 ? "$-1\r\n" : "*0\r\n";
                else synchronized (list) {
                    if (list.isEmpty()) response = args.size() == 2 ? "$-1\r\n" : "*0\r\n";
                    else if (args.size() == 2) {
                        String element = list.removeFirst();
                        byte[] bytes = element.getBytes(StandardCharsets.UTF_8);
                        response = "$" + bytes.length + "\r\n" + element + "\r\n";
                    } else {
                        int count = Integer.parseInt(args.get(2));
                        int removeCount = Math.min(count, list.size());
                        List<String> removed = new ArrayList<>();

                        for (int i = 0; i < removeCount; i++) removed.add(list.removeFirst());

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
                StringBuilder response3 = new StringBuilder();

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

                    if (list.isEmpty()) response3.append("*-1\r\n");
                    else {
                        String element = list.removeFirst();
                        response3.append("*2\r\n");
                        response3.append("$").append(args.get(1).getBytes(StandardCharsets.UTF_8).length)
                                .append("\r\n").append(args.get(1)).append("\r\n");
                        byte[] bytes = element.getBytes(StandardCharsets.UTF_8);
                        response3.append("$").append(bytes.length).append("\r\n").append(element).append("\r\n");
                    }
                }
                outputStream.write(response3.toString().getBytes(StandardCharsets.UTF_8));
                break;
            }

            case "TYPE": {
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

                for (int i = 3; i < args.size(); i += 2) {
                    fields.put(args.get(i), args.get(i + 1));
                }
                List<StreamEntry> stream = DataSignatures.streams.computeIfAbsent(
                        key, k -> new ArrayList<>()
                );
                synchronized (stream) {
                    if (id.equals("*") || id.endsWith("-*")) {
                        long timestamp = id.equals("*")
                                ? System.currentTimeMillis()
                                : Long.parseLong(id.substring(0, id.length() - 2));

                        long sequence = timestamp == 0 ? 1 : 0;

                        if (!stream.isEmpty()) {
                            String[] last = stream.getLast().id().split("-");
                            long lastTime = Long.parseLong(last[0]);
                            long lastSequence = Long.parseLong(last[1]);

                            if (timestamp < lastTime) {
                                // Return an error: timestamp is smaller than the last timestamp
                            } else if (timestamp == lastTime) {
                                sequence = lastSequence + 1;
                            }
                        }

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
                    if (!stream.isEmpty()) {
                        String[] last = stream.getLast().id().split("-");
                        long lastTime = Long.parseLong(last[0]);
                        long lastSeq = Long.parseLong(last[1]);

                        if (time < lastTime || (time == lastTime && seq <= lastSeq)) {
                            response = "-ERR The ID specified in XADD is equal or smaller than the target stream top item\r\n";
                            outputStream.write(response.getBytes());
                            break;
                        }
                    }
                    stream.add(new StreamEntry(id, fields));
                    System.out.println("New Stream entry added");
                }
                response = "$" + id.length() + "\r\n" + id + "\r\n";
                outputStream.write(response.getBytes());
                break;
            }

        }
        outputStream.flush();
    }
}