import java.io.IOException;
import java.io.InputStream;
import java.net.Socket;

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
            byte[] buffer = new byte[1024];
            int bytesRead;
            while ((bytesRead = inputStream.read(buffer))!= -1) // .read is a blocking function, it waits for the user to send data.
            {
                clientSocket.getOutputStream().write("+PONG\r\n".getBytes()); // sends raw bytes
            }
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }
}
