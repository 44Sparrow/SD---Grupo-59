import java.io.IOException;

// tipos de mensagens, só o número é que é enviado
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

    // do 10 ao 19 é só para o admin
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
