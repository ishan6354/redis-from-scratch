import java.io.*;
import java.net.Socket;
import java.nio.charset.StandardCharsets;

public class Replication {
    public static Socket connect(String host, int masterPort, int replicaPort)
            throws IOException {
        Socket socket = new Socket(host, masterPort);
        InputStream input = socket.getInputStream();
        OutputStream output = socket.getOutputStream();

        sendCommand(output, "PING");
        sendCommand(output, "REPLCONF", "listening-port",
                String.valueOf(replicaPort));
        sendCommand(output, "REPLCONF", "capa", "psync2");
        sendCommand(output, "PSYNC", "?", "-1");
        return socket;
    }

    private static void sendCommand(OutputStream output, String... args)
            throws IOException {

        StringBuilder command = new StringBuilder();
        command.append("*").append(args.length).append("\r\n");

        for (String arg : args) {
            byte[] bytes = arg.getBytes(StandardCharsets.UTF_8);

            command.append("$").append(bytes.length).append("\r\n");
            command.append(arg).append("\r\n");
        }

        output.write(command.toString().getBytes(StandardCharsets.UTF_8));
        output.flush();
    }

    private static String readLine(InputStream input) throws IOException {
        ByteArrayOutputStream response = new ByteArrayOutputStream();

        int b;
        while ((b = input.read()) != -1) {
            if (b == '\r') {
                input.read(); // Consume \n
                break;
            }
            response.write(b);
        }

        return response.toString(StandardCharsets.UTF_8);
    }
}
