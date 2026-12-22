import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.net.ServerSocket;
import java.net.Socket;

public class CoordinatorServer {

    public static void main(String[] args) throws IOException {
        int port = args.length > 0 ? Integer.parseInt(args[0]) : 12345;

        try (ServerSocket serverSocket = new ServerSocket(port)) {
            System.out.println("Coordenador à escuta na porta " + port);

            while (true) {
                Socket clientSocket = serverSocket.accept();
                System.out.println("Cliente ligado: " + clientSocket.getRemoteSocketAddress());

                Thread worker = new Thread(() -> handleClient(clientSocket));
                worker.start();
            }
        }
    }

    private static void handleClient(Socket socket) {
        try (
            Socket clientSocket = socket;
            DataInputStream in = new DataInputStream(new BufferedInputStream(clientSocket.getInputStream()));
            DataOutputStream out = new DataOutputStream(new BufferedOutputStream(clientSocket.getOutputStream()));

        ) {
            while(true) {
                int requestId = in.readInt();
                String request = in.readUTF();
                String response = "Recebido: " + request;
                
                out.writeInt(requestId);
                out.writeUTF(response);
                out.flush();
            }
        } catch (EOFException e) {
            System.out.println("Cliente desligou.");
        } catch (IOException e) {
            System.err.println("Erro na ligacão ao cliente: " + e.getMessage());
        }
    }
}
