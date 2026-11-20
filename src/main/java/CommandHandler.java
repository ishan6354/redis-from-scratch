import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

public class CommandHandler {
        public static void handle(List<String> args, OutputStream outputStream) throws IOException, InterruptedException {
            String command = args.get(0).toUpperCase();
            String header;
            String response;
            int size;
            final ScheduledExecutorService scheduler =
                    Executors.newScheduledThreadPool(1);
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
                    DataSignatures.cache.put(args.get(1),args.get(2));
                    if (args.size() == 5) {
                        String expiryType = args.get(3).toUpperCase();
                        long ttl = Long.parseLong(args.get(4));
                        if (expiryType.equals("EX")) {
                            ttl = ttl * 1000;
                        }
                        scheduler.schedule(
                                () -> DataSignatures.cache.remove(args.get(1)),
                                ttl,
                                TimeUnit.MILLISECONDS
                        );
                    }
                    outputStream.write("+OK\r\n".getBytes(StandardCharsets.UTF_8));
                    break;



                case "GET":
                    String value = DataSignatures.cache.get(args.get(1));
                    if (value == null) {
                        outputStream.write("$-1\r\n".getBytes());
                    } else {
                        byte[] data = value.getBytes();
                        header = "$" + data.length + "\r\n";
                        outputStream.write(header.getBytes());
                        outputStream.write(data);
                        outputStream.write("\r\n".getBytes());
                    }
                    break;



                case "RPUSH":
                    List<String> list = DataSignatures.listKeys.computeIfAbsent(
                            args.get(1),
                            k -> new ArrayList<>()
                    );
                    synchronized (list) {
                    for (int i = 2; i < args.size(); i++) {
                        list.add(args.get(i));
                    }
                    list.notifyAll();
                    size = list.size();
                    }
                    response = ":" + size + "\r\n";
                    outputStream.write(response.getBytes());
                    break;



                case "LPUSH":
                    List<String> list2 = DataSignatures.listKeys.computeIfAbsent(
                            args.get(1),
                            k -> new ArrayList<>()
                    );
                    synchronized (list2) {
                        for (int i = 2; i < args.size(); i++) {
                            list2.add(0,args.get(i));
                        }
                        list2.notifyAll();
                        size = list2.size();
                    }
                    String response2 = ":" + size + "\r\n";
                    outputStream.write(response2.getBytes());
                    break;


                case "LLEN": {
                    String key = args.get(1);
                    List<String> list4 = DataSignatures.listKeys.get(key);

                     size = 0;

                    if (list4 != null) {
                        synchronized (list4) {
                            size = list4.size();
                        }
                    }

                    response = ":" + size + "\r\n";

                    outputStream.write(response.getBytes(StandardCharsets.UTF_8));
                    break;
                }



                case "LRANGE": {
                    List<String> retrievedList = DataSignatures.listKeys.get(args.get(1));
                    List<String> result = new ArrayList<>();

                    if (retrievedList != null) {
                        synchronized (retrievedList) {

                            size = retrievedList.size();

                            int start = Integer.parseInt(args.get(2));
                            int stop = Integer.parseInt(args.get(3));

                            // Convert negative indexes
                            if (start < 0) start += size;
                            if (stop < 0) stop += size;

                            // Clamp indexes
                            start = Math.max(0, start);
                            stop = Math.min(size - 1, stop);

                            // Only iterate if the range is valid
                            if (start < size && start <= stop) {
                                for (int i = start; i <= stop; i++) {
                                    result.add(retrievedList.get(i));
                                }
                            }
                        }
                    }

                    StringBuilder res = new StringBuilder();
                    res.append("*").append(result.size()).append("\r\n");

                    for (String element : result) {
                        byte[] bytes = element.getBytes(StandardCharsets.UTF_8);

                        res.append("$").append(bytes.length).append("\r\n");
                        res.append(element).append("\r\n");
                    }

                    outputStream.write(res.toString().getBytes(StandardCharsets.UTF_8));
                    break;
                }

                case "LPOP": {

                    List<String> list3 = DataSignatures.listKeys.get(args.get(1));

                    if (list3 == null) {
                        response = args.size() == 2 ? "$-1\r\n" : "*0\r\n";
                    } else {

                        synchronized (list3) {

                            if (list3.isEmpty()) {
                                response = args.size() == 2 ? "$-1\r\n" : "*0\r\n";
                            }

                            else if (args.size() == 2) {

                                String element = list3.removeFirst();
                                byte[] bytes = element.getBytes(StandardCharsets.UTF_8);

                                response = "$" + bytes.length + "\r\n"
                                        + element + "\r\n";
                            }

                            else {
                                int count = Integer.parseInt(args.get(2));
                                int removeCount = Math.min(count, list3.size());

                                List<String> removed = new ArrayList<>();

                                for (int i = 0; i < removeCount; i++) {
                                    removed.add(list3.removeFirst());
                                }

                                StringBuilder sb = new StringBuilder();
                                sb.append("*").append(removed.size()).append("\r\n");

                                for (String element : removed) {
                                    byte[] bytes = element.getBytes(StandardCharsets.UTF_8);

                                    sb.append("$").append(bytes.length).append("\r\n");
                                    sb.append(element).append("\r\n");
                                }
                                response = sb.toString();
                            }


                                outputStream.write(response.getBytes(StandardCharsets.UTF_8));
                                break;
                        }
                    }}
                    case "BLPOP": {
                        double timeout = Double.parseDouble(args.get(2));

                        List<String> list4 = DataSignatures.listKeys.computeIfAbsent(
                                args.get(1),
                                k -> new ArrayList<>()
                        );

                        StringBuilder response3 = new StringBuilder();

                        synchronized (list4) {

                            long timeoutNanos = (long) (timeout * 1_000_000_000L);
                            long deadline = System.nanoTime() + timeoutNanos;

                            while (list4.isEmpty()) {

                                if (timeout == 0) {
                                    list4.wait();
                                } else {
                                    long remaining = deadline - System.nanoTime();

                                    if (remaining <= 0) {
                                        break;
                                    }

                                    long millis = remaining / 1_000_000;
                                    int nanos = (int) (remaining % 1_000_000);

                                    list4.wait(millis, nanos);
                                }
                            }

                            if (list4.isEmpty()) {
                                response3.append("*-1\r\n");
                            } else {
                                String element = list4.removeFirst();

                                response3.append("*2\r\n");

                                response3.append("$").append(args.get(1).getBytes(StandardCharsets.UTF_8).length)
                                        .append("\r\n").append(args.get(1)).append("\r\n");

                                byte[] bytes = element.getBytes(StandardCharsets.UTF_8);

                                response3.append("$").append(bytes.length)
                                        .append("\r\n").append(element).append("\r\n");
                            }
                        }

                        outputStream.write(response3.toString().getBytes(StandardCharsets.UTF_8));
                        break;
                    }


                case "TYPE":
                    String key = args.get(1);

                    if (DataSignatures.cache.containsKey(key)) {
                        response = "+string\r\n";
                    }
                    else if (DataSignatures.listKeys.containsKey(key)) {
                        response = "+list\r\n";
                    }
                    else {
                        response = "+none\r\n";
                    }

                    outputStream.write(response.getBytes(StandardCharsets.UTF_8));
                    break;
            }
        outputStream.flush();
        }
    }
