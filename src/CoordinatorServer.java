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
    private final int maxTasksInProgress;

    private final ReentrantLock accountsLock = new ReentrantLock();
    private final Map<String, String> usersPassword = new HashMap<>();
    private final Map<String, String> usersInstitution = new HashMap<>();

    private final ReentrantLock clientsLock = new ReentrantLock();
    private final Map<String, ClientSession> activeClients = new HashMap<>();

    private final ReentrantLock queuesLock = new ReentrantLock();
    private final Map<String, StageTypeQueue> stageQueues = new HashMap<>();

    public CoordinatorServer(int port, int maxOutboundQueueSize, String adminPassword, long agentReconnectTimeoutMs,
            int maxTasksInProgress) {
        this.port = port;
        this.maxOutboundQueueSize = maxOutboundQueueSize;
        this.agentReconnectTimeoutMs = agentReconnectTimeoutMs;
        this.maxTasksInProgress = maxTasksInProgress;
        // A conta do administrador já existe, por isso ninguém se pode registar com esse nome.
        usersPassword.put(ADMIN, adminPassword);
    }

    public void start() throws IOException {
        try (ServerSocket serverSocket = new ServerSocket(port)) {
            System.out.println("Coordenador à escuta na porta " + port);
            while (true) {
                Socket socket = serverSocket.accept();
                ClientSession session = new ClientSession(this, socket, maxOutboundQueueSize, maxTasksInProgress);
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

    // Devolve false se o utilizador já tiver outra sessão.
    public boolean registerActiveSession(String username, ClientSession session) {
        clientsLock.lock();
        try {
            return activeClients.putIfAbsent(username, session) == null;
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
        // Ninguém vai receber os resultados destas tarefas.
        for (Task task : session.getTasks()) {
            cancelTask(task, "O cliente desligou-se.");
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

    // Aceita a tarefa e arranca a primeira etapa. Lança IllegalArgumentException se for recusada.
    public void submitTask(ClientSession session, int reqId, Graph graph, List<String> input) {
        graph.validate();
        for (String stageType : graph.getStages().values()) {
            StageTypeQueue queue = findQueue(stageType);
            if (queue == null || !queue.hasAgents()) {
                throw new IllegalArgumentException("não há agentes do tipo " + stageType + ".");
            }
        }
        Task task = new Task(reqId, session, graph, input);
        // Primeiro fica registada e só depois arranca, para poder ser cancelada em qualquer momento.
        if (!session.addTask(task)) {
            throw new IllegalArgumentException("já tem o máximo de tarefas em curso.");
        }
        dispatchStage(task.getEntryStage());
    }

    // Põe na fila do seu tipo uma etapa que já pode ser executada.
    // POR FAZER (tokens): reservar aqui os tokens, e só pôr na fila se houver saldo.
    private void dispatchStage(Stage stage) {
        StageTypeQueue queue = findQueue(stage.getStageType());
        if (!queue.enqueueReady(stage)) {
            cancelTask(stage.getTask(), "Já não há agentes do tipo " + stage.getStageType() + ".");
        }
    }

    // Devolve null se nunca houve agentes deste tipo.
    private StageTypeQueue findQueue(String stageType) {
        queuesLock.lock();
        try {
            return stageQueues.get(stageType);
        } finally {
            queuesLock.unlock();
        }
    }

    // Termina a tarefa com erro. Não faz nada se ela já tiver acabado.
    // As etapas que estão num agente acabam, mas o seu output é ignorado.
    public void cancelTask(Task task, String reason) {
        if (!task.finish()) {
            return;
        }
        for (Stage stage : task.getStages()) {
            StageTypeQueue queue = findQueue(stage.getStageType());
            queue.removeReady(stage);
        }
        sendTaskError(task, reason);
    }

    private void sendTaskResult(Task task, List<String> output) {
        try {
            byte[] payload = Protocolo.encodeStringList(output);
            if (payload.length > Protocolo.MAX_PAYLOAD_BYTES) {
                sendTaskError(task, "O resultado é demasiado grande.");
                return;
            }
            task.getOwner().enqueueTaskResponse(
                    new Protocolo.Message(task.getRequestId(), Protocolo.MessageType.RESPONSE_OK, payload));
        } catch (IOException e) {
            sendTaskError(task, "Não foi possível enviar o resultado.");
        }
    }

    private void sendTaskError(Task task, String reason) {
        byte[] payload;
        try {
            payload = Protocolo.encodeString(reason);
        } catch (IOException e) {
            payload = null; // Texto demasiado comprido: segue o erro sem explicação.
        }
        task.getOwner().enqueueTaskResponse(
                new Protocolo.Message(task.getRequestId(), Protocolo.MessageType.RESPONSE_ERROR, payload));
    }

    // Os AgentWorkers chamam os três métodos seguintes.

    // Chama-se antes de enviar a etapa ao agente. Devolve false se a tarefa já foi cancelada.
    // POR FAZER (tokens): gastar os tokens reservados. Uma etapa repetida não paga outra vez.
    public boolean stageSent(Stage stage) {
        return !stage.getTask().isFinished();
    }

    // Avança a tarefa e põe na fila as etapas que só esperavam por esta.
    public void stageCompleted(Stage stage, List<String> output) {
        Task task = stage.getTask();
        List<Stage> ready = task.onStageCompleted(stage, output);
        if (stage.isExit()) {
            if (task.finish()) {
                sendTaskResult(task, output);
            }
            return;
        }
        for (Stage next : ready) {
            dispatchStage(next);
        }
    }

    // Dá erro às tarefas que precisam deste tipo de etapa, porque já não há agentes.
    public void cancelTasksOfType(String stageType) {
        List<ClientSession> sessions;
        clientsLock.lock();
        try {
            sessions = new ArrayList<>(activeClients.values());
        } finally {
            clientsLock.unlock();
        }
        for (ClientSession session : sessions) {
            for (Task task : session.getTasks()) {
                if (task.needsType(stageType)) {
                    cancelTask(task, "Já não há agentes do tipo " + stageType + ".");
                }
            }
        }
    }

    public static void main(String[] args) throws IOException {
        int port = args.length > 0 ? Integer.parseInt(args[0]) : 12345;
        int queueLimit = args.length > 1 ? Integer.parseInt(args[1]) : 64;
        String adminPassword = args.length > 2 ? args[2] : "admin";
        long agentReconnectTimeoutMs = args.length > 3 ? Long.parseLong(args[3]) : 30000;
        int maxTasksInProgress = args.length > 4 ? Integer.parseInt(args[4]) : 32;
        new CoordinatorServer(port, queueLimit, adminPassword, agentReconnectTimeoutMs, maxTasksInProgress).start();
    }
}
