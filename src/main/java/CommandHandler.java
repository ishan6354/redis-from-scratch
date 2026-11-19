import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.util.List;

    public class CommandHandler {
        public static void handle(List<String> args, OutputStream outputStream) throws IOException {
            String command = args.get(0).toUpperCase();
            String header;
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
                    Cache.cache.put(args.get(1),args.get(2));
                    outputStream.write("+OK\r\n".getBytes());
                    break;

                case "GET":
                    String value = Cache.cache.get(args.get(1));
                    if (value == null) {
                        outputStream.write("$-1\r\n".getBytes());
                    } else {
                        byte[] data = value.getBytes();
                        header = "$" + data.length + "\r\n";
                        outputStream.write(header.getBytes(StandardCharsets.UTF_8));
                        outputStream.write(data);
                        outputStream.write("\r\n".getBytes(StandardCharsets.UTF_8));
                    }
                    break;
            }
            outputStream.flush();
        }
    }
