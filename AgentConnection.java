import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.Socket;
import java.util.List;

// Uma ligação do coordenador a um agente, com uma thread só para ela.
public class AgentConnection {

    private final Socket socket;
    private final DataInputStream in;
    private final DataOutputStream out;
    private final StageQueue queue;

    public AgentConnection(String host, int port, StageQueue queue) throws IOException {
        this.socket = new Socket(host, port);
        this.in = new DataInputStream(new BufferedInputStream(socket.getInputStream()));
        this.out = new DataOutputStream(new BufferedOutputStream(socket.getOutputStream()));
        this.queue = queue;
    }

    public void start() {
        queue.connectionOpened();
        new Thread(() -> work()).start();
    }

    // O trabalho da thread: tirar uma etapa da fila, tratá-la, e repetir.
    private void work() {
        try {
            boolean connected = true;
            while (connected) {
                Stage stage = queue.take();
                try {
                    stage.complete(execute(stage.getWords()));
                } catch (IOException e) {
                    stage.fail("o agente não respondeu");
                    connected = false;
                }
            }
            socket.close();
        } catch (InterruptedException | IOException e) {
            System.err.println("Erro na ligação ao agente: " + e.getMessage());
        } finally {
            queue.connectionLost();
        }
    }

    // Envia as palavras ao agente e espera pela resposta.
    // Não precisa de lock: só a thread desta ligação chama este método.
    private List<String> execute(List<String> words) throws IOException {
        Messages.writeStrings(out, words);
        out.flush();
        return Messages.readStrings(in);
    }
}
