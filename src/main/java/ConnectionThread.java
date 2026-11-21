import resources.RESPParser;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.Socket;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class ConnectionThread implements  Runnable {
    Socket clientSocket;
    ConnectionThread(Socket clientSocket) {
        this.clientSocket = clientSocket;
    }
    @Override
    public void run() {
        InputStream inputStream = null;
        try {
            inputStream = clientSocket.getInputStream();
            OutputStream outputStream = clientSocket.getOutputStream();
            List<String> args;
            boolean[] inTransaction ={false};
            List<List<String>> transactionQueue = new ArrayList<>();
            Map<String, Long> watchedKeys = new HashMap<>();
            while (true) // .read is a blocking function, it waits for the user to send data.
            {
                args = RESPParser.parseCommand(inputStream);
                CommandHandler.handle(args,outputStream,inTransaction,transactionQueue,watchedKeys);// sends raw bytes
            }
        } catch (IOException | InterruptedException e) {
            throw new RuntimeException(e);
        }
    }
}
