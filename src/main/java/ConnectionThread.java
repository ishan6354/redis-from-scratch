import resources.RESPParser;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.Socket;
import java.util.ArrayList;
import java.util.List;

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
            while (true) // .read is a blocking function, it waits for the user to send data.
            {
                args = RESPParser.parseCommand(inputStream);
                CommandHandler.handle(args,outputStream,inTransaction[0],transactionQueue);// sends raw bytes
            }
        } catch (IOException e) {
            throw new RuntimeException(e);
        } catch (InterruptedException e) {
            throw new RuntimeException(e);
        }
    }
}
