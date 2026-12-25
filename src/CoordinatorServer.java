import java.io.IOException;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.locks.ReentrantLock;

public class CoordinatorServer {
    private final int port;
    private final int maxOutboundQueueSize;

    private final ReentrantLock accountsLock = new ReentrantLock();
    private final Map<String, String> usersPassword = new HashMap<>();
    private final Map<String, String> usersInstitution = new HashMap<>();

    private final ReentrantLock clientsLock = new ReentrantLock();
    private final Map<String, ClientSession> activeClients = new HashMap<>();

    public CoordinatorServer(int port, int maxOutboundQueueSize) {
        this.port = port;
        this.maxOutboundQueueSize = maxOutboundQueueSize;
    }

    public void start() throws IOException {
        try (ServerSocket serverSocket = new ServerSocket(port)) {
            System.out.println("Coordenador à escuta na porta " + port);
            while (true) {
                Socket socket = serverSocket.accept();
                ClientSession session = new ClientSession(this, socket, maxOutboundQueueSize);
                session.start();
            }
        }
    }

    public boolean registerUser(String user, String pass, String inst) {
        accountsLock.lock();
        try {
            if (user == null || user.isBlank() || usersPassword.containsKey(user)) {
                return false;
            }
            usersPassword.put(user, pass);
            usersInstitution.put(user, (inst == null || inst.isBlank()) ? "default" : inst);
            return true;
        } finally {
            accountsLock.unlock();
        }
    }

    public boolean authenticate(String user, String pass) {
        accountsLock.lock();
        try {
            String expected = usersPassword.get(user);
            return expected != null && expected.equals(pass);
        } finally {
            accountsLock.unlock();
        }
    }

    public void registerActiveSession(String username, ClientSession session) {
        clientsLock.lock();
        try {
            activeClients.put(username, session);
        } finally {
            clientsLock.unlock();
        }
    }

    public void disconnectClient(ClientSession session) {
        String user = session.getUsername();
        if (user != null) {
            clientsLock.lock();
            try {
                activeClients.remove(user, session);
            } finally {
                clientsLock.unlock();
            }
        }
    }

    public List<String> getClientState(ClientSession session) {
        return List.of("user=" + session.getUsername(), "tasks=0", "usage=0");
    }

    public List<String> getAdminState() {
        clientsLock.lock();
        try {
            return List.of("activeClients=" + activeClients.size());
        } finally {
            clientsLock.unlock();
        }
    }

    public static void main(String[] args) throws IOException {
        int port = args.length > 0 ? Integer.parseInt(args[0]) : 12345;
        int queueLimit = args.length > 1 ? Integer.parseInt(args[1]) : 64;
        new CoordinatorServer(port, queueLimit).start();
    }
}
