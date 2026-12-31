import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.net.Socket;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

// Chamados pela thread de leitura, por isso não podem fazer pedidos ao servidor nem demorar.
interface NotificationListener {
    void onTaskBlocked(String taskName);
    void onTaskResumed(String taskName);
    void onConnectionLost(); // não é chamado quando é o próprio cliente a fechar a ligação
}

class PendingRequest {
    final int requestId;
    final String taskName;
    final Condition responseReady;
    Protocolo.Message response;
    boolean completed = false;
    boolean failed = false;
    String errorMessage;

    PendingRequest(int requestId, String taskName, ReentrantLock pendingLock) {
        this.requestId = requestId;
        this.taskName = taskName;
        this.responseReady = pendingLock.newCondition();
    }
}

public class ClientStub {
    private Socket socket;
    private DataInputStream in;
    private DataOutputStream out;

    private final ReentrantLock writeLock = new ReentrantLock();
    private final ReentrantLock pendingLock = new ReentrantLock();
    private final Map<Integer, PendingRequest> pendingRequests = new HashMap<>();

    private int nextRequestId = 1;
    private boolean closed = false;
    private NotificationListener listener;
    private Thread readerThread;

    public void connect(String host, int port, NotificationListener listener) throws IOException {
        closeQuietly();
        this.listener = listener;
        this.socket = new Socket(host, port);
        this.in = new DataInputStream(new BufferedInputStream(socket.getInputStream()));
        this.out = new DataOutputStream(new BufferedOutputStream(socket.getOutputStream()));

        pendingLock.lock();
        try {
            closed = false;
            pendingRequests.clear();
            nextRequestId = 1;
        } finally {
            pendingLock.unlock();
        }

        readerThread = new Thread(this::readerLoop, "client-reader");
        readerThread.setDaemon(true);
        readerThread.start();
    }

    public void register(String user, String pass, String inst) throws IOException {
        byte[] payload = Protocolo.encodeAuth(user, pass, inst);
        sendAndWait(Protocolo.MessageType.REGISTER, null, payload);
    }

    public void login(String user, String pass) throws IOException {
        byte[] payload = Protocolo.encodeAuth(user, pass, "");
        sendAndWait(Protocolo.MessageType.LOGIN, null, payload);
    }

    // Envia uma tarefa e espera pelo resultado. O taskName só serve para a identificar nas notificações.
    // Lança IOException se a tarefa for recusada, der erro ou se a ligação cair.
    public List<String> submitTask(String taskName, Graph graph, List<String> input) throws IOException {
        byte[] payload = Protocolo.encodeTask(graph, input);
        if (payload.length > Protocolo.MAX_PAYLOAD_BYTES) {
            throw new IOException("A tarefa é demasiado grande.");
        }
        Protocolo.Message resp = sendAndWait(Protocolo.MessageType.SUBMIT_TASK, taskName, payload);
        return Protocolo.decodeStringList(resp.getPayload());
    }

    public List<String> queryState() throws IOException {
        Protocolo.Message resp = sendAndWait(Protocolo.MessageType.QUERY_CLIENT_STATE, null, new byte[0]);
        return Protocolo.decodeStringList(resp.getPayload());
    }

    public List<String> queryAdminState() throws IOException {
        Protocolo.Message resp = sendAndWait(Protocolo.MessageType.QUERY_ADMIN_STATE, null, new byte[0]);
        return Protocolo.decodeStringList(resp.getPayload());
    }

    public void addAgent(String stageType, String host, int port, int n) throws IOException {
        byte[] payload = Protocolo.encodeAgent(stageType, host, port, n);
        sendAndWait(Protocolo.MessageType.ADD_AGENT, null, payload);
    }

    // Põe a zero os tokens gastos por um cliente (não mexe nos da instituição).
    public void startNewClientWindow(String user) throws IOException {
        sendAndWait(Protocolo.MessageType.NEW_CLIENT_WINDOW, null, Protocolo.encodeString(user));
    }

    // Põe a zero os tokens gastos por uma instituição (não mexe nos dos seus clientes).
    public void startNewInstitutionWindow(String inst) throws IOException {
        sendAndWait(Protocolo.MessageType.NEW_INSTITUTION_WINDOW, null, Protocolo.encodeString(inst));
    }

    private Protocolo.Message sendAndWait(Protocolo.MessageType type, String taskName, byte[] payload)
            throws IOException {
        int reqId;
        PendingRequest pending;

        pendingLock.lock();
        try {
            if (closed) {
                throw new IOException("Ligação fechada.");
            }
            reqId = nextRequestId++;
            pending = new PendingRequest(reqId, taskName, pendingLock);
            pendingRequests.put(reqId, pending);
        } finally {
            pendingLock.unlock();
        }

        Protocolo.Message msg = new Protocolo.Message(reqId, type, payload);
        writeLock.lock();
        try {
            msg.writeTo(out);
        } catch (IOException e) {
            failRequest(reqId, "Erro ao enviar pedido: " + e.getMessage());
            throw e;
        } finally {
            writeLock.unlock();
        }

        pendingLock.lock();
        try {
            while (!pending.completed && !pending.failed && !closed) {
                try {
                    pending.responseReady.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    pendingRequests.remove(reqId);
                    throw new IOException("Pedido interrompido.", e);
                }
            }
            if (pending.failed) {
                throw new IOException(pending.errorMessage != null ? pending.errorMessage : "Erro no servidor.");
            }
            if (closed && !pending.completed) {
                throw new IOException("Ligação encerrada antes de receber resposta.");
            }
            return pending.response;
        } finally {
            pendingLock.unlock();
        }
    }

    private void failRequest(int reqId, String reason) {
        pendingLock.lock();
        try {
            PendingRequest pending = pendingRequests.remove(reqId);
            if (pending != null) {
                pending.failed = true;
                pending.errorMessage = reason;
                pending.responseReady.signal();
            }
        } finally {
            pendingLock.unlock();
        }
    }

    private void readerLoop() {
        String failureReason = "Ligação encerrada pelo servidor.";
        try {
            while (true) {
                Protocolo.Message msg = Protocolo.Message.readFrom(in);
                Protocolo.MessageType type = msg.getType();

                if (type.isNotification()) {
                    notifyListener(msg);
                    continue;
                }

                pendingLock.lock();
                try {
                    PendingRequest pending = pendingRequests.remove(msg.getRequestId());
                    if (pending != null) {
                        if (type == Protocolo.MessageType.RESPONSE_ERROR) {
                            pending.failed = true;
                            pending.errorMessage = Protocolo.decodeString(msg.getPayload());
                        } else {
                            pending.completed = true;
                            pending.response = msg;
                        }
                        pending.responseReady.signal();
                    }
                } finally {
                    pendingLock.unlock();
                }
            }
        } catch (EOFException e) {
            failureReason = "Servidor fechou a ligação.";
        } catch (IOException e) {
            failureReason = "Erro de leitura: " + e.getMessage();
        } finally {
            boolean lost = failAllPending(failureReason);
            closeQuietly();
            if (lost && listener != null) {
                listener.onConnectionLost();
            }
        }
    }

    // A notificação só traz o requestId: é aqui que se descobre o nome da tarefa.
    private void notifyListener(Protocolo.Message msg) {
        PendingRequest pending;
        pendingLock.lock();
        try {
            pending = pendingRequests.get(msg.getRequestId());
        } finally {
            pendingLock.unlock();
        }
        if (pending == null || listener == null) {
            return;
        }
        if (msg.getType() == Protocolo.MessageType.NOTIFY_TASK_BLOCKED) {
            listener.onTaskBlocked(pending.taskName);
        } else {
            listener.onTaskResumed(pending.taskName);
        }
    }

    // Acorda com erro todas as threads à espera. Devolve false se a ligação já estava fechada.
    private boolean failAllPending(String reason) {
        pendingLock.lock();
        try {
            boolean wasOpen = !closed;
            closed = true;
            for (PendingRequest pending : pendingRequests.values()) {
                pending.failed = true;
                pending.errorMessage = reason;
                pending.responseReady.signal();
            }
            pendingRequests.clear();
            return wasOpen;
        } finally {
            pendingLock.unlock();
        }
    }

    public void close() {
        failAllPending("Cliente fechou a ligação.");
        closeQuietly();
    }

    private void closeQuietly() {
        try {
            if (socket != null && !socket.isClosed()) {
                socket.close();
            }
        } catch (IOException ignored) {
        }
    }
}
