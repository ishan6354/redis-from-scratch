import resources.CountingInputStream;
import resources.RESPParser;
import java.io.*;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;

public class Replication {

    private static long replicationOffset = 0;

    public static Socket connect(String host, int masterPort, int replicaPort)
            throws IOException {

        Socket socket = new Socket(host, masterPort);

        InputStream input = socket.getInputStream();
        OutputStream output = socket.getOutputStream();


        // 1. PING
        sendCommand(output, "PING");
        System.out.println(readLine(input));

        // 2. REPLCONF listening-port
        sendCommand(output, "REPLCONF", "listening-port",
                String.valueOf(replicaPort));
        System.out.println(readLine(input));

        // 3. REPLCONF capa
        sendCommand(output, "REPLCONF", "capa", "psync2");
        System.out.println(readLine(input));

        // 4. PSYNC
        sendCommand(output, "PSYNC", "?", "-1");
        System.out.println(readLine(input));
        // Read RDB bulk string header
        String bulkHeader = readLine(input);
        // Extract length
        int length = Integer.parseInt(bulkHeader.substring(1));
        // Read RDB bytes
        byte[] rdb = input.readNBytes(length);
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

    public static void listenForCommands(Socket socket) {
        try {
            CountingInputStream input = new CountingInputStream(socket.getInputStream());
            OutputStream output = socket.getOutputStream();
            while (true) {
                List<String> command = RESPParser.parseCommand(input);

                if (command == null) {
                    break;
                }

                replicationOffset = input.getCount();

                if (command.get(0).equalsIgnoreCase("REPLCONF")
                        && command.get(1).equalsIgnoreCase("GETACK")) {

                    String response =
                            "*3\r\n" +
                                    "$8\r\nREPLCONF\r\n" +
                                    "$3\r\nACK\r\n" +
//                                    "$" + String.valueOf(replicationOffset).length() + "\r\n" +
//                                    replicationOffset + "\r\n";
                                    "$"+ String.valueOf(1) +"\r\n"+String.valueOf(0) +"\r\n";


                    output.write(response.getBytes(StandardCharsets.UTF_8));
                    output.flush();

                    continue;
                }

                CommandHandler.handle(
                        command,
                        new ByteArrayOutputStream(),
                        new boolean[]{false},
                        new ArrayList<>(),
                        new HashMap<>()
                );
            }

        } catch (Exception e) {
            e.printStackTrace();
        }
    }

    private static String readLine(InputStream input) throws IOException {
        ByteArrayOutputStream response = new ByteArrayOutputStream();

        int b;
        while ((b = input.read()) != -1) {
            if (b == '\r') {
                input.read();
                break;
            }
            response.write(b);
        }

        return response.toString(StandardCharsets.UTF_8);
    }
}