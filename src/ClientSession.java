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
    private final ArrayDeque<Protocolo.Message> outboundQueue = new ArrayDeque<>();
    private final Map<Integer, Task> tasks = new HashMap<>(); // requestId -> tarefa em curso

    private User user; // null até ao login
    private boolean isAdmin = false;
    private boolean closed = false;

    private final Thread readerThread;
    private final Thread writerThread;

    public ClientSession(CoordinatorServer server, Socket socket, int outboundLimit, int maxTasksInProgress) {
        this.server = server;
        this.socket = socket;
        this.outboundLimit = outboundLimit;
        this.maxTasksInProgress = maxTasksInProgress;
        this.readerThread = new Thread(this::readerLoop, "session-reader-" + socket.getPort());
        this.writerThread = new Thread(this::writerLoop, "session-writer-" + socket.getPort());
    }

    public void start() {
        readerThread.start();
        writerThread.start();
    }

    // Devolve null se ainda não fez login.
    public User getUser() {
        sessionLock.lock();
        try {
            return user;
        } finally {
            sessionLock.unlock();
        }
    }

    // Devolve false se o cliente já tiver o máximo de tarefas em curso ou se já se tiver desligado.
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

    // Cópia, para se poder percorrer sem o lock.
    public List<Task> getTasks() {
        sessionLock.lock();
        try {
            return new ArrayList<>(tasks.values());
        } finally {
            sessionLock.unlock();
        }
    }

    // A resposta final e as notificações de uma tarefa. Nunca espera, mesmo com a fila cheia, para
    // que um cliente lento não prenda as threads dos agentes. A fila não cresce sem limite, porque
    // cada tarefa só tem uma resposta, cada etapa só bloqueia uma vez, e a tarefa continua a contar
    // para o máximo até a resposta ser escrita.
    public void enqueueTaskResponse(Protocolo.Message msg) {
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

    // Espera se a fila estiver cheia, por isso só deve ser chamada pela thread de leitura deste cliente.
    public void enqueue(Protocolo.Message msg) throws InterruptedException {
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
                Protocolo.Message msg = Protocolo.Message.readFrom(in);
                handleMessage(msg);
            }
        } catch (EOFException | InterruptedException e) {
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
        } catch (IOException e) {
            System.err.println("Erro na leitura da sessão: " + e.getMessage());
        } finally {
            closeSession();
        }
    }

    private void handleMessage(Protocolo.Message msg) throws IOException, InterruptedException {
        Protocolo.MessageType type = msg.getType();
        int reqId = msg.getRequestId();

        if (type == Protocolo.MessageType.REGISTER) {
            AuthData auth = decodeAuth(msg.getPayload());
            boolean ok = server.registerUser(auth.user, auth.pass, auth.inst);
            reply(reqId, ok, ok ? "Registado." : "Utilizador já existe ou inválido.");
            return;
        }

        if (type == Protocolo.MessageType.LOGIN) {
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

        if (type == Protocolo.MessageType.QUERY_CLIENT_STATE) {
            byte[] payload = Protocolo.encodeStringList(server.getClientState(this));
            enqueue(new Protocolo.Message(reqId, Protocolo.MessageType.RESPONSE_OK, payload));
        } else if (type == Protocolo.MessageType.QUERY_ADMIN_STATE) {
            byte[] payload = Protocolo.encodeStringList(server.getAdminState());
            enqueue(new Protocolo.Message(reqId, Protocolo.MessageType.RESPONSE_OK, payload));
        } else if (type == Protocolo.MessageType.ADD_AGENT) {
            addAgent(reqId, msg.getPayload());
        } else if (type == Protocolo.MessageType.SUBMIT_TASK) {
            submitTask(reqId, msg.getPayload());
        } else if (type == Protocolo.MessageType.NEW_CLIENT_WINDOW
                || type == Protocolo.MessageType.NEW_INSTITUTION_WINDOW) {
            startNewWindow(reqId, type, Protocolo.decodeString(msg.getPayload()));
        } else {
            reply(reqId, false, "Operação ainda não suportada neste bloco: " + type);
        }
    }

    // Cada ligação só faz um login, e cada utilizador só pode ter uma ligação.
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
            // A ligação caiu durante o login: liberta o nome, para o utilizador poder voltar a entrar.
            server.disconnectClient(this);
            return;
        }
        reply(reqId, true, "Autenticado.");
    }

    // Só responde já se a tarefa for recusada. Caso contrário, a resposta segue quando ela acabar.
    private void submitTask(int reqId, byte[] payload) throws IOException, InterruptedException {
        try {
            Protocolo.TaskData data = Protocolo.decodeTask(payload);
            server.submitTask(this, reqId, data.graph(), data.input());
        } catch (IllegalArgumentException e) {
            reply(reqId, false, "Tarefa recusada: " + e.getMessage());
        }
    }

    // Nova janela de tokens para um cliente ou para uma instituição, conforme o tipo do pedido.
    private void startNewWindow(int reqId, Protocolo.MessageType type, String name)
            throws IOException, InterruptedException {
        try {
            if (type == Protocolo.MessageType.NEW_CLIENT_WINDOW) {
                server.startNewClientWindow(name);
            } else {
                server.startNewInstitutionWindow(name);
            }
        } catch (IllegalArgumentException e) {
            reply(reqId, false, "Não foi possível iniciar a janela: " + e.getMessage());
            return;
        }
        reply(reqId, true, "Nova janela iniciada.");
    }

    private void addAgent(int reqId, byte[] payload) throws IOException, InterruptedException {
        DataInputStream in = new DataInputStream(new ByteArrayInputStream(payload));
        String stageType = in.readUTF();
        String host = in.readUTF();
        int port = in.readInt();
        int n = in.readInt();
        try {
            server.addAgent(stageType, host, port, n);
        } catch (IOException | IllegalArgumentException e) {
            reply(reqId, false, "Não foi possível adicionar o agente: " + e.getMessage());
            return;
        }
        reply(reqId, true, "Agente adicionado.");
    }

    private void reply(int reqId, boolean ok, String text) throws IOException, InterruptedException {
        Protocolo.MessageType respType = ok ? Protocolo.MessageType.RESPONSE_OK : Protocolo.MessageType.RESPONSE_ERROR;
        enqueue(new Protocolo.Message(reqId, respType, Protocolo.encodeString(text)));
    }

    private void writerLoop() {
        try (DataOutputStream out = new DataOutputStream(new BufferedOutputStream(socket.getOutputStream()))) {
            while (true) {
                Protocolo.Message msg;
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
            Thread.currentThread().interrupt();
        } catch (IOException e) {
            System.err.println("Erro na escrita da sessão: " + e.getMessage());
        } finally {
            closeSession();
        }
    }

    // Só depois de a resposta ser escrita é que a tarefa deixa de contar para o máximo.
    // Não faz nada se a resposta era de outro tipo de pedido.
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

    private record AuthData(String user, String pass, String inst) {}

    private static AuthData decodeAuth(byte[] payload) throws IOException {
        try (DataInputStream dis = new DataInputStream(new ByteArrayInputStream(payload))) {
            return new AuthData(dis.readUTF(), dis.readUTF(), dis.readUTF());
        }
    }
}
