import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.BufferedReader;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.Socket;

public class AgentClient {
    public static void main(String[] args) throws IOException {
        if (args.length < 2) {
            System.err.println("Uso: java AgentClient <host> <porto>");
            System.err.println("  cada pedido: uma linha com o número de strings, seguida das strings, uma por linha");
            System.exit(1);
        }
        Socket socket = new Socket(args[0], Integer.parseInt(args[1]));
        DataInputStream in = new DataInputStream(new BufferedInputStream(socket.getInputStream()));
        DataOutputStream out = new DataOutputStream(new BufferedOutputStream(socket.getOutputStream()));

        BufferedReader stdin = new BufferedReader(new InputStreamReader(System.in));
        String line;
        while ((line = stdin.readLine()) != null) {
            int count;
            try {
                count = Integer.parseInt(line.trim());
            } catch (NumberFormatException e) {
                System.out.println("esperado o número de strings do pedido");
                continue;
            }
            out.writeInt(count);
            for (int i = 0; i < count; i++) {
                if ((line = stdin.readLine()) == null) {
                    socket.close();
                    return;
                }
                out.writeUTF(line);
            }
            out.flush();

            count = in.readInt();
            System.out.println("<- resposta com " + count + " strings");
            for (int i = 0; i < count; i++) {
                System.out.println("<- " + in.readUTF());
            }
        }
        socket.close();
    }
}
