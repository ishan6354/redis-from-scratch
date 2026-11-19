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
            byte[] buffer = new byte[1024];
            List<String> args;
            while (inputStream.read(buffer)!= -1) // .read is a blocking function, it waits for the user to send data.
            {
                System.out.println("inputStream.read(buffer)!= -1");
                args = RESPParser.parseCommand(inputStream);
                System.out.println(args);
                CommandHandler.handle(args,outputStream);// sends raw bytes
            }
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }
}
