import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.BufferedReader;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.Socket;

public class CoordinatorClient {

    public static void main(String[] args) throws IOException {
        if (args.length != 2) {
            System.err.println("Uso: java CoordinatorClient <host> <porto>");
            return;
        }

        String host = args[0];
        int port = Integer.parseInt(args[1]);

        try (Socket socket = new Socket(host, port);
             DataInputStream in = new DataInputStream(new BufferedInputStream(socket.getInputStream()));
             DataOutputStream out = new DataOutputStream(new BufferedOutputStream(socket.getOutputStream()));
             BufferedReader keyboard = new BufferedReader(new InputStreamReader(System.in))
        ) {
            System.out.println("Ligado. Escreve texto para enviar:");

            String request;
            int nextRequestId = 1;
            
            while ((request = keyboard.readLine()) != null) {
                int requestId = nextRequestId++;

                out.writeInt(requestId);
                out.writeUTF(request);
                out.flush();
                
                int responseId = in.readInt();
                String response = in.readUTF();

                if (responseId != requestId) {
                    throw new IOException( "Resposta inesperada: esperava o pedido " + requestId + ", recebi " + responseId);
                } 
                System.out.println("Resposta ao pedido #" + responseId + ": " + response);
            }
        }
    }
}
