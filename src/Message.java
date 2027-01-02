import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

// Uma mensagem entre o cliente e o servidor, e a conversão dos conteúdos de e para bytes.
// Formato: requestId (int) | tipo (int) | tamanho (int) | conteúdo (bytes).
public class Message {
    private final int requestId;
    private final MessageType type;
    private final byte[] payload;

    public Message(int requestId, MessageType type, byte[] payload) {
        this.requestId = requestId;
        this.type = type;
        this.payload = (payload != null) ? payload : new byte[0];
    }

    public int getRequestId() {
        return requestId;
    }

    public MessageType getType() {
        return type;
    }

    public byte[] getPayload() {
        return payload;
    }

    public void writeTo(DataOutputStream out) throws IOException {
        out.writeInt(requestId);
        out.writeInt(type.getCode());
        out.writeInt(payload.length);
        if (payload.length > 0) {
            out.write(payload);
        }
        out.flush();
    }

    public static Message readFrom(DataInputStream in) throws IOException {
        int requestId = in.readInt();
        int typeCode = in.readInt();
        int length = in.readInt();

        byte[] payload = new byte[length];
        if (length > 0) {
            in.readFully(payload);
        }
        return new Message(requestId, MessageType.fromCode(typeCode), payload);
    }

    public static byte[] encodeString(String text) throws IOException {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        try (DataOutputStream dos = new DataOutputStream(baos)) {
            dos.writeUTF(text != null ? text : "");
        }
        return baos.toByteArray();
    }

    public static String decodeString(byte[] data) throws IOException {
        if (data == null || data.length == 0) {
            return "";
        }
        try (DataInputStream dis = new DataInputStream(new ByteArrayInputStream(data))) {
            return dis.readUTF();
        }
    }

    public static byte[] encodeStringList(List<String> list) throws IOException {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        try (DataOutputStream dos = new DataOutputStream(baos)) {
            List<String> safeList = (list != null) ? list : List.of();
            dos.writeInt(safeList.size());
            for (String item : safeList) {
                dos.writeUTF(item != null ? item : "");
            }
        }
        return baos.toByteArray();
    }

    public static List<String> decodeStringList(byte[] data) throws IOException {
        List<String> list = new ArrayList<>();
        if (data == null || data.length == 0) {
            return list;
        }
        try (DataInputStream dis = new DataInputStream(new ByteArrayInputStream(data))) {
            int count = dis.readInt();
            if (count < 0) {
                throw new IOException("Número de elementos inválido: " + count);
            }
            for (int i = 0; i < count; i++) {
                list.add(dis.readUTF());
            }
        }
        return list;
    }

    public static byte[] encodeAgent(String stageType, String host, int port, int n) throws IOException {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        try (DataOutputStream dos = new DataOutputStream(baos)) {
            dos.writeUTF(stageType != null ? stageType : "");
            dos.writeUTF(host != null ? host : "");
            dos.writeInt(port);
            dos.writeInt(n);
        }
        return baos.toByteArray();
    }

    public static byte[] encodeAuth(String user, String pass, String inst) throws IOException {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        try (DataOutputStream dos = new DataOutputStream(baos)) {
            dos.writeUTF(user != null ? user : "");
            dos.writeUTF(pass != null ? pass : "");
            dos.writeUTF(inst != null ? inst : "");
        }
        return baos.toByteArray();
    }

    // O conteúdo de um pedido SUBMIT_TASK.
    public static class TaskData {
        final Graph graph;
        final List<String> input;

        TaskData(Graph graph, List<String> input) {
            this.graph = graph;
            this.input = input;
        }
    }

    // Formato: nº de etapas, (id, tipo) de cada uma, nº de ligações, (origem, destino) de cada uma, input.
    public static byte[] encodeTask(Graph graph, List<String> input) throws IOException {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        try (DataOutputStream dos = new DataOutputStream(baos)) {
            int links = 0;
            dos.writeInt(graph.getNodes().size());
            for (Map.Entry<String, String> stage : graph.getNodes().entrySet()) {
                dos.writeUTF(stage.getKey());
                dos.writeUTF(stage.getValue());
                links += graph.getSuccessors(stage.getKey()).size();
            }
            dos.writeInt(links);
            for (String from : graph.getNodes().keySet()) {
                for (String to : graph.getSuccessors(from)) {
                    dos.writeUTF(from);
                    dos.writeUTF(to);
                }
            }
            dos.write(encodeStringList(input));
        }
        return baos.toByteArray();
    }

    // Lança IOException se houver etapas repetidas ou ligações inválidas.
    public static TaskData decodeTask(byte[] data) throws IOException {
        try (DataInputStream dis = new DataInputStream(new ByteArrayInputStream(data))) {
            Graph graph = new Graph();
            int stages = dis.readInt();
            for (int i = 0; i < stages; i++) {
                graph.addNode(dis.readUTF(), dis.readUTF());
            }
            int links = dis.readInt();
            for (int i = 0; i < links; i++) {
                graph.addEdge(dis.readUTF(), dis.readUTF());
            }
            return new TaskData(graph, decodeStringList(dis.readAllBytes()));
        }
    }

    public static class AgentRef {
        final String stageType;
        final String host;
        final int port;

        AgentRef(String stageType, String host, int port) {
            this.stageType = stageType;
            this.host = host;
            this.port = port;
        }
    }

    public static byte[] encodeAgentRemove(String stageType, String host, int port) throws IOException {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        try (DataOutputStream dos = new DataOutputStream(baos)) {
            dos.writeUTF(stageType != null ? stageType : "");
            dos.writeUTF(host != null ? host : "");
            dos.writeInt(port);
        }
        return baos.toByteArray();
    }

    public static AgentRef decodeAgentRemove(byte[] data) throws IOException {
        try (DataInputStream dis = new DataInputStream(new ByteArrayInputStream(data))) {
            return new AgentRef(dis.readUTF(), dis.readUTF(), dis.readInt());
        }
    }
}
