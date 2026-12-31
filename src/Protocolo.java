import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

public class Protocolo {
    public static final int MAX_PAYLOAD_BYTES = 16 * 1024 * 1024; // 16 MB

    public enum MessageType {
        REGISTER(1),
        LOGIN(2),
        SUBMIT_TASK(3),
        QUERY_CLIENT_STATE(4),

        QUERY_ADMIN_STATE(10),
        ADD_AGENT(11),
        REMOVE_AGENT(12),
        NEW_CLIENT_WINDOW(13),
        NEW_INSTITUTION_WINDOW(14),

        RESPONSE_OK(20),
        RESPONSE_ERROR(21),

        NOTIFY_TASK_BLOCKED(30),
        NOTIFY_TASK_RESUMED(31);

        private final int code;

        MessageType(int code) {
            this.code = code;
        }

        public int getCode() {
            return code;
        }

        // Os códigos de 10 a 19 são pedidos que só o administrador pode fazer.
        public boolean isAdminOnly() {
            return code >= 10 && code < 20;
        }

        public boolean isNotification() {
            return this == NOTIFY_TASK_BLOCKED || this == NOTIFY_TASK_RESUMED;
        }

        public static MessageType fromCode(int code) throws IOException {
            for (MessageType t : values()) {
                if (t.code == code) {
                    return t;
                }
            }
            throw new IOException("Tipo de mensagem desconhecido: " + code);
        }
    }

    public static class Message {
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

            if (length < 0 || length > MAX_PAYLOAD_BYTES) {
                throw new IOException("Comprimento do payload inválido: " + length);
            }

            byte[] payload = new byte[length];
            if (length > 0) {
                in.readFully(payload);
            }
            return new Message(requestId, MessageType.fromCode(typeCode), payload);
        }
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
            dos.writeUTF(stageType);
            dos.writeUTF(host);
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
    public record TaskData(Graph graph, List<String> input) {}

    // Formato: nº de etapas, (id, tipo) de cada uma, nº de ligações, (origem, destino) de cada uma, input.
    public static byte[] encodeTask(Graph graph, List<String> input) throws IOException {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        try (DataOutputStream dos = new DataOutputStream(baos)) {
            int links = 0;
            dos.writeInt(graph.getStages().size());
            for (Map.Entry<String, String> stage : graph.getStages().entrySet()) {
                dos.writeUTF(stage.getKey());
                dos.writeUTF(stage.getValue());
                links += graph.getSuccessors(stage.getKey()).size();
            }
            dos.writeInt(links);
            for (String from : graph.getStages().keySet()) {
                for (String to : graph.getSuccessors(from)) {
                    dos.writeUTF(from);
                    dos.writeUTF(to);
                }
            }
            dos.write(encodeStringList(input));
        }
        return baos.toByteArray();
    }

    // Lança IllegalArgumentException se houver etapas repetidas ou ligações inválidas.
    public static TaskData decodeTask(byte[] data) throws IOException {
        try (DataInputStream dis = new DataInputStream(new ByteArrayInputStream(data))) {
            Graph graph = new Graph();
            int stages = dis.readInt();
            for (int i = 0; i < stages; i++) {
                graph.addStage(dis.readUTF(), dis.readUTF());
            }
            int links = dis.readInt();
            for (int i = 0; i < links; i++) {
                graph.addLink(dis.readUTF(), dis.readUTF());
            }
            return new TaskData(graph, decodeStringList(dis.readAllBytes()));
        }
    }
}
