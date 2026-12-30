import java.io.IOException;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.locks.ReentrantLock;

public class CoordinatorServer {
    private static final String ADMIN = "admin";

    private final int port;
    private final int maxOutboundQueueSize;
    private final long agentReconnectTimeoutMs;

    private final ReentrantLock accountsLock = new ReentrantLock();
    private final Map<String, String> usersPassword = new HashMap<>();
    private final Map<String, String> usersInstitution = new HashMap<>();

    private final ReentrantLock clientsLock = new ReentrantLock();
    private final Map<String, ClientSession> activeClients = new HashMap<>();

    private final ReentrantLock queuesLock = new ReentrantLock();
    private final Map<String, StageTypeQueue> stageQueues = new HashMap<>();

    public CoordinatorServer(int port, int maxOutboundQueueSize, String adminPassword, long agentReconnectTimeoutMs) {
        this.port = port;
        this.maxOutboundQueueSize = maxOutboundQueueSize;
        this.agentReconnectTimeoutMs = agentReconnectTimeoutMs;
        // A conta do administrador já existe, por isso ninguém se pode registar com esse nome.
        usersPassword.put(ADMIN, adminPassword);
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

    public boolean isAdmin(String user) {
        return ADMIN.equals(user);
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

    // Abre n ligações ao agente, cada uma com o seu worker. Lança IOException se não conseguir ligar.
    public void addAgent(String stageType, String host, int port, int n) throws IOException {
        if (n < 1) {
            throw new IllegalArgumentException("o número de etapas concorrentes tem de ser pelo menos 1.");
        }
        StageTypeQueue queue;
        queuesLock.lock();
        try {
            queue = stageQueues.computeIfAbsent(stageType, StageTypeQueue::new);
        } finally {
            queuesLock.unlock();
        }
        if (queue.findAgent(host, port) != null) {
            throw new IllegalArgumentException("esse agente já está registado.");
        }

        // Primeiro abrem-se as ligações todas, para não registar um agente que não responde.
        AgentInfo agent = new AgentInfo(host, port, n);
        List<AgentWorker> workers = new ArrayList<>();
        for (int i = 0; i < n; i++) {
            workers.add(new AgentWorker(this, queue, agent));
        }
        queue.addAgent(agent);
        for (AgentWorker worker : workers) {
            new Thread(worker, "agent-worker-" + port).start();
        }
    }

    public long getAgentReconnectTimeoutMs() {
        return agentReconnectTimeoutMs;
    }

    // Os AgentWorkers chamam os três métodos seguintes.
    // POR FAZER: dependem da submissão de tarefas e dos tokens, que ainda não existem.

    // Gasta os tokens reservados para a etapa. Uma etapa repetida não paga outra vez.
    public void stageSent(Stage stage) {
    }

    // Avança a tarefa e põe na fila as etapas que só esperavam por esta.
    public void stageCompleted(Stage stage, List<String> output) {
    }

    // Dá erro às tarefas que precisam deste tipo de etapa, porque já não há agentes.
    public void cancelTasksOfType(String stageType) {
    }

    public static void main(String[] args) throws IOException {
        int port = args.length > 0 ? Integer.parseInt(args[0]) : 12345;
        int queueLimit = args.length > 1 ? Integer.parseInt(args[1]) : 64;
        String adminPassword = args.length > 2 ? args[2] : "admin";
        long agentReconnectTimeoutMs = args.length > 3 ? Long.parseLong(args[3]) : 30000;
        new CoordinatorServer(port, queueLimit, adminPassword, agentReconnectTimeoutMs).start();
    }
}
