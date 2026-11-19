import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.util.List;

    public class CommandHandler {
        public static void handle(List<String> args, OutputStream outputStream) throws IOException {
            String command = args.get(0).toUpperCase();
            switch (command) {
                case "PING":
                    outputStream.write("+PONG\r\n".getBytes(StandardCharsets.UTF_8));
                    break;

                case "ECHO":
                    byte[] message = args.get(1).getBytes(StandardCharsets.UTF_8);
                    String header = "$" + message.length + "\r\n";
                    outputStream.write(header.getBytes(StandardCharsets.UTF_8));
                    outputStream.write(message);
                    outputStream.write("\r\n".getBytes(StandardCharsets.UTF_8));
                    break;
            }
            outputStream.flush();
        }
    }
