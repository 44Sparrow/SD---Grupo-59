import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class CoordinatorServer {

    public static void main(String[] args) throws IOException {
        if (args.length < 5 || args.length % 4 != 1) {
            System.err.println("Uso: java CoordinatorServer <porto> <tipo> <host> <porto do agente> <N> [<tipo> <host> <porto do agente> <N> ...]");
            return;
        }

        int port = Integer.parseInt(args[0]);

        // Para cada letra, a fila de etapas dessa letra.
        Map<String, StageQueue> queues = new HashMap<>();
        for (int i = 1; i < args.length; i += 4) {
            String type = args[i];
            String agentHost = args[i + 1];
            int agentPort = Integer.parseInt(args[i + 2]);
            int maxStages = Integer.parseInt(args[i + 3]);

            if (!queues.containsKey(type)) {
                queues.put(type, new StageQueue(type));
            }
            try {
                // Um agente que aguenta N etapas ao mesmo tempo tem N ligações.
                for (int n = 0; n < maxStages; n++) {
                    new AgentConnection(agentHost, agentPort, queues.get(type)).start();
                }
            } catch (IOException e) {
                System.err.println("Não consegui ligar ao agente " + type + " em " + agentHost + ":" + agentPort);
                System.exit(1);
            }
        }

        try (ServerSocket serverSocket = new ServerSocket(port)) {
            System.out.println("Coordenador à escuta na porta " + port);

            while (true) {
                Socket clientSocket = serverSocket.accept();
                System.out.println("Cliente ligado: " + clientSocket.getRemoteSocketAddress());

                Thread worker = new Thread(() -> handleClient(clientSocket, queues));
                worker.start();
            }
        }
    }

    // Executa as etapas por ordem: o resultado de cada uma é o input da seguinte.
    private static List<String> runTask(List<String> path, List<String> words, Map<String, StageQueue> queues) throws IOException, InterruptedException {
        for (String type : path) {
            if (!queues.containsKey(type)) {
                throw new IOException("não há agentes do tipo " + type);
            }
        }

        List<String> current = words;
        for (String type : path) {
            Stage stage = new Stage(current);
            queues.get(type).put(stage);
            current = stage.waitForResult();
        }
        return current;
    }

    private static void handleClient(Socket socket, Map<String, StageQueue> queues) {
        try (
            Socket clientSocket = socket;
            DataInputStream in = new DataInputStream(new BufferedInputStream(clientSocket.getInputStream()));
            DataOutputStream out = new DataOutputStream(new BufferedOutputStream(clientSocket.getOutputStream()));

        ) {
            while(true) {
                int requestId = in.readInt();
                List<String> path = Messages.readStrings(in);
                List<String> words = Messages.readStrings(in);

                List<String> response;
                try {
                    response = runTask(path, words, queues);
                } catch (IOException e) {
                    response = List.of("Erro: " + e.getMessage());
                }

                out.writeInt(requestId);
                Messages.writeStrings(out, response);
                out.flush();
            }
        } catch (EOFException e) {
            System.out.println("Cliente desligou.");
        } catch (IOException | InterruptedException e) {
            System.err.println("Erro na ligacão ao cliente: " + e.getMessage());
        }
    }
}
