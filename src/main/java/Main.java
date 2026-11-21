import java.io.IOException;
import java.io.InputStream;
import java.io.PrintWriter;
import java.net.ServerSocket;
import java.net.Socket;
public class Main {
  public static void main(String[] args){ 
    System.out.println("Logs from your program will appear here!");
       ServerSocket serverSocket = null;
       Socket clientSocket = null;
      int port = args.length >= 2 && "--port".equals(args[0]) ? Integer.parseInt(args[1]) : 6379;
       try {
         serverSocket = new ServerSocket(port);
         serverSocket.setReuseAddress(true);
         while(true){
             clientSocket = serverSocket.accept();
             System.out.println("New client connected");
             ConnectionThread connectionThread = new ConnectionThread(clientSocket);
             Thread thread = new Thread(connectionThread);
             thread.start();
         }
       } catch (IOException e) {
         System.out.println("IOException: " + e.getMessage());
       } finally {
         try {
           if (clientSocket != null) {
             clientSocket.close();
           }
         } catch (IOException e) {
           System.out.println("IOException: " + e.getMessage());
         }
       }
  }
}
