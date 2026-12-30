import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.Socket;
import java.util.ArrayList;
import java.util.List;

// Uma ligação a um agente. É usada por uma só thread, por isso não precisa de locks.
public class AgentStub {
    private final Socket socket;
    private final DataInputStream in;
    private final DataOutputStream out;

    public AgentStub(String host, int port) throws IOException {
        socket = new Socket(host, port);
        in = new DataInputStream(new BufferedInputStream(socket.getInputStream()));
        out = new DataOutputStream(new BufferedOutputStream(socket.getOutputStream()));
    }

    // Envia os inputs de uma etapa e espera pelo output.
    // Se lançar IOException, a ligação já não serve: fecha-se e cria-se outro stub.
    public List<String> execute(List<String> inputs) throws IOException {
        out.writeInt(inputs.size());
        for (String input : inputs) {
            out.writeUTF(input);
        }
        out.flush();

        int count = in.readInt();
        List<String> outputs = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            outputs.add(in.readUTF());
        }
        return outputs;
    }

    public void close() {
        try {
            socket.close();
        } catch (IOException ignored) {
        }
    }
}
