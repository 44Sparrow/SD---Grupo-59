import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.ArrayList;
import java.util.List;

public class MockAgent {
    public static void main(String[] args) throws IOException {
        if (args.length < 2) {
            System.err.println("Uso: java MockAgent <tipo> <porto> [delayMs]");
            System.exit(1);
        }
        String stageType = args[0];
        int port = Integer.parseInt(args[1]);
        long delayMs = args.length > 2 ? Long.parseLong(args[2]) : 50;

        try (ServerSocket server = new ServerSocket(port)) {
            System.out.println("MockAgent [" + stageType + "] à escuta na porta " + port + " (delay=" + delayMs + "ms)");
            while (true) {
                Socket client = server.accept();
                Thread.ofVirtual().start(() -> handleConnection(client, stageType, delayMs));
            }
        }
    }

    private static void handleConnection(Socket socket, String stageType, long delayMs) {
        try (socket;
             DataInputStream in = new DataInputStream(new BufferedInputStream(socket.getInputStream()));
             DataOutputStream out = new DataOutputStream(new BufferedOutputStream(socket.getOutputStream()))) {
            while (true) {
                int count = in.readInt();
                List<String> inputs = new ArrayList<>(count);
                for (int i = 0; i < count; i++) {
                    inputs.add(in.readUTF());
                }
                if (delayMs > 0) {
                    Thread.sleep(delayMs);
                }
                out.writeInt(inputs.size());
                for (String s : inputs) {
                    out.writeUTF(s + ":" + stageType);
                }
                out.flush();
            }
        } catch (EOFException ignored) {
        } catch (Exception e) {
            System.err.println("MockAgent [" + stageType + "] ligação encerrada: " + e.getMessage());
        }
    }
}
