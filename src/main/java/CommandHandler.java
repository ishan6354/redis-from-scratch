import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

public class CommandHandler {
        public static void handle(List<String> args, OutputStream outputStream) throws IOException {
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
                    for (int i = 2; i < args.size(); i++) {
                        list.add(args.get(i));
                    }
                    response = ":" + list.size() + "\r\n";
                    outputStream.write(response.getBytes());
                    break;



                case "LPUSH":
                    List<String> list2 = DataSignatures.listKeys.computeIfAbsent(
                            args.get(1),
                            k -> new ArrayList<>()
                    );
                    for (int i = 2; i < args.size(); i++) {
                        list2.add(0,args.get(i));
                    }
                    String response2 = ":" + list2.size() + "\r\n";
                    outputStream.write(response2.getBytes());
                    break;



                case "LLEN":
                    size = DataSignatures.listKeys.get(args.get(1))!=null?DataSignatures.listKeys.get(args.get(1)).size():0;
                    response = ":" + size + "\r\n";
                    outputStream.write(response.getBytes());
                    break;



                case "LRANGE":
                    List<String> retrivedList = DataSignatures.listKeys.get(args.get(1));
                    List<String> result = new ArrayList<>();

                    if(retrivedList != null) {
                    size = retrivedList.size();
                    int start = Integer.parseInt(args.get(2));
                    int stop = Math.min(size - 1,Integer.parseInt(args.get(3)));

                    if (start < 0) start = size + start;
                    if (stop < 0) stop = size + stop;

                    if(start<0)start=0;
                    if(stop<0)stop=0;

                    for (int i = start; i <= stop; i++) {
                        result.add(retrivedList.get(i));
                    }}

                    StringBuilder res = new StringBuilder();
                    res.append("*").append(result.size()).append("\r\n");

                    for (String element : result) {
                        byte[] bytes = element.getBytes();

                        res.append("$").append(bytes.length).append("\r\n");
                        res.append(element).append("\r\n");
                    }
                    outputStream.write(res.toString().getBytes());
                    break;

                case "LPOP":
                    String key = args.get(1);
                    List<String> list3 = DataSignatures.listKeys.get(key);

                    if (list3 == null || list3.isEmpty()) {
                        response = args.size() == 2 ? "$-1\r\n" : "*0\r\n";


                    } else {
                        if (args.size() == 2) {
                            String element = list3.removeFirst();
                            byte[] bytes = element.getBytes();
                            response = "$" + bytes.length + "\r\n" + element + "\r\n";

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
                    }

                    outputStream.write(response.getBytes(StandardCharsets.UTF_8));
                    break;




            }

        outputStream.flush();}
    }
