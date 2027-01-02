import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.net.Socket;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

public class ClientSession {
    private final CoordinatorServer server;
    private final Socket socket;
    private final int outboundLimit;
    private final int maxTasksInProgress;

    private final ReentrantLock sessionLock = new ReentrantLock();
    private final Condition queueNotEmpty = sessionLock.newCondition();
    private final Condition queueNotFull = sessionLock.newCondition();
    private final ArrayDeque<Message> outboundQueue = new ArrayDeque<>();
    private final Map<Integer, Task> tasks = new HashMap<>(); // requestId -> tarefa

    private User user; // null antes do login
    private boolean isAdmin = false;
    private boolean closed = false;

    public ClientSession(CoordinatorServer server, Socket socket, int outboundLimit, int maxTasksInProgress) {
        this.server = server;
        this.socket = socket;
        this.outboundLimit = outboundLimit;
        this.maxTasksInProgress = maxTasksInProgress;
    }

    public void start() {
        new Thread(() -> readerLoop(), "leitura").start();
        new Thread(() -> writerLoop(), "escrita").start();
    }

    // null se ainda não fez login
    public User getUser() {
        sessionLock.lock();
        try {
            return user;
        } finally {
            sessionLock.unlock();
        }
    }

    // false se já tem tarefas a mais ou se já se desligou
    public boolean addTask(Task task) {
        sessionLock.lock();
        try {
            if (closed || tasks.size() >= maxTasksInProgress) {
                return false;
            }
            tasks.put(task.getRequestId(), task);
            return true;
        } finally {
            sessionLock.unlock();
        }
    }

    // devolve uma cópia para não precisar do lock depois
    public List<Task> getTasks() {
        sessionLock.lock();
        try {
            return new ArrayList<>(tasks.values());
        } finally {
            sessionLock.unlock();
        }
    }

    // para a resposta e os avisos de uma tarefa
    // não espera mesmo com a fila cheia, senão um cliente lento prendia os agentes
    // a fila não cresce para sempre porque há um máximo de tarefas por cliente
    public void enqueueTaskResponse(Message msg) {
        sessionLock.lock();
        try {
            if (closed) {
                return;
            }
            outboundQueue.addLast(msg);
            queueNotEmpty.signal();
        } finally {
            sessionLock.unlock();
        }
    }

    // se a fila estiver cheia fica à espera, só a thread de leitura é que deve usar este
    public void enqueue(Message msg) throws InterruptedException {
        sessionLock.lock();
        try {
            while (!closed && outboundQueue.size() >= outboundLimit) {
                queueNotFull.await();
            }
            if (closed) {
                return;
            }
            outboundQueue.addLast(msg);
            queueNotEmpty.signal();
        } finally {
            sessionLock.unlock();
        }
    }

    private void readerLoop() {
        try (DataInputStream in = new DataInputStream(new BufferedInputStream(socket.getInputStream()))) {
            while (true) {
                Message msg = Message.readFrom(in);
                handleMessage(msg);
            }
        } catch (EOFException e) {
            // o cliente saiu
        } catch (InterruptedException e) {
        } catch (IOException e) {
            System.err.println("Erro na leitura da sessão: " + e.getMessage());
        } finally {
            closeSession();
        }
    }

    private void handleMessage(Message msg) throws IOException, InterruptedException {
        MessageType type = msg.getType();
        int reqId = msg.getRequestId();

        if (type == MessageType.REGISTER) {
            AuthData auth = decodeAuth(msg.getPayload());
            boolean ok = server.registerUser(auth.user, auth.pass, auth.inst);
            reply(reqId, ok, ok ? "Registado." : "Utilizador já existe ou inválido.");
            return;
        }

        if (type == MessageType.LOGIN) {
            login(reqId, decodeAuth(msg.getPayload()));
            return;
        }

        boolean isAuth;
        boolean admin;
        sessionLock.lock();
        try {
            isAuth = user != null;
            admin = isAdmin;
        } finally {
            sessionLock.unlock();
        }
        if (!isAuth) {
            reply(reqId, false, "Autenticação obrigatória.");
            return;
        }
        if (type.isAdminOnly() && !admin) {
            reply(reqId, false, "Só o administrador pode fazer este pedido.");
            return;
        }

        if (type == MessageType.QUERY_CLIENT_STATE) {
            byte[] payload = Message.encodeStringList(server.getClientState(this));
            enqueue(new Message(reqId, MessageType.RESPONSE_OK, payload));
        } else if (type == MessageType.QUERY_ADMIN_STATE) {
            byte[] payload = Message.encodeStringList(server.getAdminState());
            enqueue(new Message(reqId, MessageType.RESPONSE_OK, payload));
        } else if (type == MessageType.ADD_AGENT) {
            addAgent(reqId, msg.getPayload());
        } else if (type == MessageType.REMOVE_AGENT) {
            removeAgent(reqId, msg.getPayload());
        } else if (type == MessageType.SUBMIT_TASK) {
            submitTask(reqId, msg.getPayload());
        } else if (type == MessageType.NEW_CLIENT_WINDOW
                || type == MessageType.NEW_INSTITUTION_WINDOW) {
            startNewWindow(reqId, type, Message.decodeString(msg.getPayload()));
        } else {
            reply(reqId, false, "Pedido inválido.");
        }
    }

    // um login por ligação e uma ligação por utilizador
    private void login(int reqId, AuthData auth) throws IOException, InterruptedException {
        if (getUser() != null) {
            reply(reqId, false, "Esta ligação já está autenticada.");
            return;
        }
        User account = server.authenticate(auth.user, auth.pass);
        if (account == null) {
            reply(reqId, false, "Credenciais inválidas.");
            return;
        }
        if (!server.registerActiveSession(auth.user, this)) {
            reply(reqId, false, "Esse utilizador já está ligado.");
            return;
        }
        boolean alreadyClosed;
        sessionLock.lock();
        try {
            user = account;
            isAdmin = server.isAdmin(auth.user);
            alreadyClosed = closed;
        } finally {
            sessionLock.unlock();
        }
        if (alreadyClosed) {
            // a ligação caiu a meio do login, libertamos o nome para poder entrar outra vez
            server.disconnectClient(this);
            return;
        }
        reply(reqId, true, "Autenticado.");
    }

    // aqui só respondemos se a tarefa for recusada, senão a resposta vai no fim
    private void submitTask(int reqId, byte[] payload) throws IOException, InterruptedException {
        try {
            Message.TaskData data = Message.decodeTask(payload);
            server.submitTask(this, reqId, data.graph, data.input);
        } catch (IOException e) {
            reply(reqId, false, "Tarefa recusada: " + e.getMessage());
        }
    }

    // nova janela de um cliente ou de uma instituição
    private void startNewWindow(int reqId, MessageType type, String name)
            throws IOException, InterruptedException {
        try {
            if (type == MessageType.NEW_CLIENT_WINDOW) {
                server.startNewClientWindow(name);
            } else {
                server.startNewInstitutionWindow(name);
            }
        } catch (IOException e) {
            reply(reqId, false, "Não foi possível iniciar a janela: " + e.getMessage());
            return;
        }
        reply(reqId, true, "Nova janela iniciada.");
    }

    private void addAgent(int reqId, byte[] payload) throws IOException, InterruptedException {
        String stageType;
        String host;
        int port;
        int n;
        try (DataInputStream in = new DataInputStream(new ByteArrayInputStream(payload))) {
            stageType = in.readUTF();
            host = in.readUTF();
            port = in.readInt();
            n = in.readInt();
        }
        try {
            server.addAgent(stageType, host, port, n);
        } catch (IOException e) {
            reply(reqId, false, "Não foi possível adicionar o agente: " + e.getMessage());
            return;
        }
        reply(reqId, true, "Agente adicionado.");
    }

    private void removeAgent(int reqId, byte[] payload) throws IOException, InterruptedException {
        String stageType;
        String host;
        int port;
        try (DataInputStream in = new DataInputStream(new ByteArrayInputStream(payload))) {
            stageType = in.readUTF();
            host = in.readUTF();
            port = in.readInt();
        }
        try {
            server.removeAgent(stageType, host, port, this, reqId);
        } catch (IOException e) {
            reply(reqId, false, "Não foi possível remover o agente: " + e.getMessage());
        }
    }

    private void reply(int reqId, boolean ok, String text) throws IOException, InterruptedException {
        MessageType respType = ok ? MessageType.RESPONSE_OK : MessageType.RESPONSE_ERROR;
        enqueue(new Message(reqId, respType, Message.encodeString(text)));
    }

    private void writerLoop() {
        try (DataOutputStream out = new DataOutputStream(new BufferedOutputStream(socket.getOutputStream()))) {
            while (true) {
                Message msg;
                sessionLock.lock();
                try {
                    while (!closed && outboundQueue.isEmpty()) {
                        queueNotEmpty.await();
                    }
                    if (closed && outboundQueue.isEmpty()) {
                        break;
                    }
                    msg = outboundQueue.removeFirst();
                    queueNotFull.signal();
                } finally {
                    sessionLock.unlock();
                }
                msg.writeTo(out);
                if (!msg.getType().isNotification()) {
                    removeTask(msg.getRequestId());
                }
            }
        } catch (InterruptedException e) {
        } catch (IOException e) {
            System.err.println("Erro na escrita da sessão: " + e.getMessage());
        } finally {
            closeSession();
        }
    }

    // a tarefa só deixa de contar depois de mandarmos a resposta
    // se for outro tipo de pedido não faz nada
    private void removeTask(int reqId) {
        sessionLock.lock();
        try {
            tasks.remove(reqId);
        } finally {
            sessionLock.unlock();
        }
    }

    private void closeSession() {
        sessionLock.lock();
        try {
            if (closed) {
                return;
            }
            closed = true;
            queueNotEmpty.signalAll();
            queueNotFull.signalAll();
        } finally {
            sessionLock.unlock();
        }
        server.disconnectClient(this);
        try {
            socket.close();
        } catch (IOException ignored) {
        }
    }

    private static class AuthData {
        final String user;
        final String pass;
        final String inst;

        AuthData(String user, String pass, String inst) {
            this.user = user;
            this.pass = pass;
            this.inst = inst;
        }
    }

    private static AuthData decodeAuth(byte[] payload) throws IOException {
        try (DataInputStream dis = new DataInputStream(new ByteArrayInputStream(payload))) {
            return new AuthData(dis.readUTF(), dis.readUTF(), dis.readUTF());
        }
    }
}
