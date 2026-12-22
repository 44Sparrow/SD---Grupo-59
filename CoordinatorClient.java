import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.BufferedReader;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.Socket;
import java.util.List;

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
            System.out.println("Ligado. Escreve o caminho e as palavras, por exemplo: A-B sol lua");

            String request;
            int nextRequestId = 1;
            
            while ((request = keyboard.readLine()) != null) {
                List<String> parts = List.of(request.trim().split(" +"));
                if (parts.size() < 2) {
                    System.out.println("Falta o caminho ou as palavras. Exemplo: A-B sol lua");
                    continue;
                }
                List<String> path = List.of(parts.get(0).split("-"));
                List<String> words = parts.subList(1, parts.size());

                int requestId = nextRequestId++;

                out.writeInt(requestId);
                Messages.writeStrings(out, path);
                Messages.writeStrings(out, words);
                out.flush();
                
                int responseId = in.readInt();
                List<String> response = Messages.readStrings(in);

                if (responseId != requestId) {
                    throw new IOException( "Resposta inesperada: esperava o pedido " + requestId + ", recebi " + responseId);
                } 
                System.out.println("Resposta ao pedido #" + responseId + ": " + response);
            }
        }
    }
}
