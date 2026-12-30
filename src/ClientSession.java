import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.net.Socket;
import java.util.ArrayDeque;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

public class ClientSession {
    private final CoordinatorServer server;
    private final Socket socket;
    private final int outboundLimit;

    private final ReentrantLock sessionLock = new ReentrantLock();
    private final Condition queueNotEmpty = sessionLock.newCondition();
    private final Condition queueNotFull = sessionLock.newCondition();
    private final ArrayDeque<Protocolo.Message> outboundQueue = new ArrayDeque<>();

    private String username;
    private boolean authenticated = false;
    private boolean isAdmin = false;
    private boolean closed = false;

    private final Thread readerThread;
    private final Thread writerThread;

    public ClientSession(CoordinatorServer server, Socket socket, int outboundLimit) {
        this.server = server;
        this.socket = socket;
        this.outboundLimit = outboundLimit;
        this.readerThread = new Thread(this::readerLoop, "session-reader-" + socket.getPort());
        this.writerThread = new Thread(this::writerLoop, "session-writer-" + socket.getPort());
    }

    public void start() {
        readerThread.start();
        writerThread.start();
    }

    public String getUsername() {
        sessionLock.lock();
        try {
            return username;
        } finally {
            sessionLock.unlock();
        }
    }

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
            AuthData auth = decodeAuth(msg.getPayload());
            boolean ok = server.authenticate(auth.user, auth.pass);
            if (ok) {
                sessionLock.lock();
                try {
                    username = auth.user;
                    authenticated = true;
                    isAdmin = server.isAdmin(auth.user);
                } finally {
                    sessionLock.unlock();
                }
                server.registerActiveSession(auth.user, this);
                reply(reqId, true, "Autenticado.");
            } else {
                reply(reqId, false, "Credenciais inválidas.");
            }
            return;
        }

        boolean isAuth;
        boolean admin;
        sessionLock.lock();
        try {
            isAuth = authenticated;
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
        } else {
            reply(reqId, false, "Operação ainda não suportada neste bloco: " + type);
        }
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
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (IOException e) {
            System.err.println("Erro na escrita da sessão: " + e.getMessage());
        } finally {
            closeSession();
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
