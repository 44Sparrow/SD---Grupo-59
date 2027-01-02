import java.io.IOException;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.concurrent.locks.ReentrantLock;

public class CoordinatorServer {
    private static final String ADMIN = "admin";

    private final int port;
    private final int maxOutboundQueueSize;
    private final long agentReconnectTimeoutMs;
    private final int maxTasksInProgress;
    private final int tokenCostT;
    private final int defaultLC;
    private final int defaultLI;

    private final ReentrantLock accountsLock = new ReentrantLock();
    private final Map<String, User> users = new HashMap<>();
    private final Map<String, Institution> institutions = new HashMap<>();

    private final ReentrantLock clientsLock = new ReentrantLock();
    private final Map<String, ClientSession> activeClients = new HashMap<>();

    private final ReentrantLock queuesLock = new ReentrantLock();
    private final Map<String, StageTypeQueue> stageQueues = new HashMap<>();

    public CoordinatorServer(int port, int maxOutboundQueueSize, String adminPassword, long agentReconnectTimeoutMs,
            int maxTasksInProgress, int tokenCostT, int defaultLC, int defaultLI) {
        this.port = port;
        this.maxOutboundQueueSize = maxOutboundQueueSize;
        this.agentReconnectTimeoutMs = agentReconnectTimeoutMs;
        this.maxTasksInProgress = maxTasksInProgress;
        this.tokenCostT = tokenCostT;
        this.defaultLC = defaultLC;
        this.defaultLI = defaultLI;
        // a conta do admin já fica criada, ninguém se regista com este nome
        users.put(ADMIN, new User(ADMIN, adminPassword, null, 0));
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

    // cria a conta e a instituição também, se ainda não existir
    public boolean registerUser(String user, String pass, String inst) {
        accountsLock.lock();
        try {
            if (user == null || user.isBlank() || users.containsKey(user)) {
                return false;
            }
            String instName = (inst == null || inst.isBlank()) ? "default" : inst;
            Institution institution = institutions.get(instName);
            if (institution == null) {
                institution = new Institution(instName, defaultLI, tokenCostT);
                institutions.put(instName, institution);
            }
            users.put(user, new User(user, pass, institution, defaultLC));
            return true;
        } finally {
            accountsLock.unlock();
        }
    }

    // null se o nome ou a password estiverem errados
    public User authenticate(String user, String pass) {
        accountsLock.lock();
        try {
            User account = users.get(user);
            return (account != null && account.getPassword().equals(pass)) ? account : null;
        } finally {
            accountsLock.unlock();
        }
    }

    public boolean isAdmin(String user) {
        return ADMIN.equals(user);
    }

    // false se já estiver ligado noutro sítio
    public boolean registerActiveSession(String username, ClientSession session) {
        clientsLock.lock();
        try {
            return activeClients.putIfAbsent(username, session) == null;
        } finally {
            clientsLock.unlock();
        }
    }

    public void disconnectClient(ClientSession session) {
        User user = session.getUser();
        if (user != null) {
            clientsLock.lock();
            try {
                activeClients.remove(user.getUsername(), session);
            } finally {
                clientsLock.unlock();
            }
        }
        // já ninguém vai receber estas respostas
        for (Task task : session.getTasks()) {
            cancelTask(task, "O cliente desligou-se.");
        }
    }

    // o que o cliente vê: tokens dele, da instituição e as suas tarefas
    public List<String> getClientState(ClientSession session) {
        User user = session.getUser();
        List<String> state = new ArrayList<>();
        state.add("Utilizador: " + user.getUsername());
        if (!isAdmin(user.getUsername())) { // o admin não tem tokens
            state.addAll(user.getInstitution().getUsage(user));
        }
        for (Task task : session.getTasks()) {
            state.add(task.describe());
        }
        return state;
    }

    // o que o admin vê: agentes, etapas, tokens e tarefas de todos
    // vamos copiando uma parte de cada vez para não parar o servidor
    public List<String> getAdminState() {
        List<Institution> allInstitutions;
        List<User> allUsers;
        accountsLock.lock();
        try {
            allInstitutions = new ArrayList<>(institutions.values());
            allUsers = new ArrayList<>(users.values());
        } finally {
            accountsLock.unlock();
        }
        List<StageTypeQueue> allQueues;
        queuesLock.lock();
        try {
            allQueues = new ArrayList<>(stageQueues.values());
        } finally {
            queuesLock.unlock();
        }
        List<Task> allTasks = new ArrayList<>();
        for (ClientSession session : getActiveSessions()) {
            allTasks.addAll(session.getTasks());
        }

        // contar as etapas à espera e as bloqueadas de cada tipo
        Map<String, Integer> waiting = new HashMap<>();
        for (Task task : allTasks) {
            task.countWaiting(waiting);
        }
        Map<String, Integer> blocked = new HashMap<>();
        for (Institution institution : allInstitutions) {
            institution.countBlocked(blocked);
        }

        List<String> state = new ArrayList<>();
        for (StageTypeQueue queue : allQueues) {
            String type = queue.getStageType();
            state.addAll(queue.describeAgents());
            state.add("Etapas " + type + ": " + waiting.getOrDefault(type, 0) + " à espera de outras, "
                    + queue.countReady() + " prontas, " + blocked.getOrDefault(type, 0) + " bloqueadas");
        }
        for (Institution institution : allInstitutions) {
            state.add(institution.describeTokens());
        }
        for (User user : allUsers) {
            if (!isAdmin(user.getUsername())) {
                state.add(user.getInstitution().describeTokens(user));
            }
        }
        for (Task task : allTasks) {
            state.add("Cliente " + task.getUser().getUsername() + ", " + task.describe());
        }
        return state;
    }

    // devolve uma cópia para não precisar do lock depois
    private List<ClientSession> getActiveSessions() {
        clientsLock.lock();
        try {
            return new ArrayList<>(activeClients.values());
        } finally {
            clientsLock.unlock();
        }
    }

    // abre n ligações ao agente, cada uma com o seu worker
    public void addAgent(String stageType, String host, int port, int n) throws IOException {
        if (n < 1) {
            throw new IOException("o número de etapas concorrentes tem de ser pelo menos 1.");
        }
        if (port < 1 || port > 65535) {
            throw new IOException("o porto tem de estar entre 1 e 65535.");
        }
        StageTypeQueue queue;
        queuesLock.lock();
        try {
            queue = stageQueues.get(stageType);
            if (queue == null) {
                queue = new StageTypeQueue(stageType);
                stageQueues.put(stageType, queue);
            }
        } finally {
            queuesLock.unlock();
        }
        if (queue.findAgent(host, port) != null) {
            throw new IOException("esse agente já está registado.");
        }

        // ligamos primeiro, assim não fica registado um agente que não responde
        AgentInfo agent = new AgentInfo(host, port, n);
        List<AgentWorker> workers = new ArrayList<>();
        for (int i = 0; i < n; i++) {
            workers.add(new AgentWorker(this, queue, agent));
        }
        queue.addAgent(agent);
        for (AgentWorker worker : workers) {
            new Thread(worker, "agente").start();
        }
    }

    public void removeAgent(String stageType, String host, int port, ClientSession admin, int reqId)
            throws IOException {
        StageTypeQueue queue = findQueue(stageType);
        if (queue == null) {
            throw new IOException("não existem agentes do tipo " + stageType + ".");
        }
        AgentInfo agent = queue.findAgent(host, port);
        if (agent == null) {
            throw new IOException("agente não encontrado ou já em remoção.");
        }
        if (!queue.startRemoval(agent, admin, reqId)) {
            throw new IOException("o agente já está a ser removido.");
        }
    }

    public long getAgentReconnectTimeoutMs() {
        return agentReconnectTimeoutMs;
    }

    // aceita a tarefa e começa a primeira etapa, dá IOException se for recusada
    public void submitTask(ClientSession session, int reqId, Graph graph, List<String> input) throws IOException {
        if (isAdmin(session.getUser().getUsername())) {
            throw new IOException("o administrador não submete tarefas.");
        }
        graph.validate();
        for (String stageType : graph.getNodes().values()) {
            StageTypeQueue queue = findQueue(stageType);
            if (queue == null || !queue.hasAgents()) {
                throw new IOException("não há agentes do tipo " + stageType + ".");
            }
        }
        Task task = new Task(reqId, session, graph, input);
        // guardar antes de começar, para dar para cancelar a qualquer altura
        if (!session.addTask(task)) {
            throw new IOException("já tem o máximo de tarefas em curso.");
        }
        dispatchStage(task.getEntryStage());
    }

    // se houver tokens a etapa vai para a fila, senão fica bloqueada
    public void dispatchStage(Stage stage) {
        Task task = stage.getTask();
        Institution institution = task.getUser().getInstitution();
        if (institution.tryReserve(stage)) {
            resumeStages(enqueueReserved(stage));
            return;
        }
        task.onStageBlocked();
        if (task.isFinished()) {
            // a tarefa foi cancelada entretanto, tirar a etapa das bloqueadas
            institution.removeBlocked(stage);
        }
    }

    // mete na fila as etapas que estavam bloqueadas e já têm tokens
    // isto pode desbloquear mais etapas, por isso guardamos as que faltam nesta lista
    public void resumeStages(List<Stage> stages) {
        Queue<Stage> pending = new ArrayDeque<>(stages);
        while (!pending.isEmpty()) {
            Stage stage = pending.remove();
            stage.getTask().onStageResumed();
            pending.addAll(enqueueReserved(stage));
        }
    }

    // mete a etapa na fila do tipo dela, se já não for preciso devolve os tokens
    // devolve as etapas que ficaram desbloqueadas com esses tokens
    private List<Stage> enqueueReserved(Stage stage) {
        Task task = stage.getTask();
        Institution institution = task.getUser().getInstitution();
        StageTypeQueue queue = findQueue(stage.getStageType());
        if (!queue.enqueueReady(stage)) {
            List<Stage> freed = new ArrayList<>(institution.releaseReservation(stage));
            freed.addAll(abortTask(task, "Já não há agentes do tipo " + stage.getStageType() + "."));
            return freed;
        }
        if (task.isFinished() && queue.removeReady(stage)) {
            // a tarefa foi cancelada antes de a etapa entrar na fila
            return institution.releaseReservation(stage);
        }
        return List.of();
    }

    // nova janela só deste cliente
    public void startNewClientWindow(String username) throws IOException {
        User user;
        accountsLock.lock();
        try {
            user = users.get(username);
        } finally {
            accountsLock.unlock();
        }
        if (user == null || isAdmin(username)) {
            throw new IOException("não existe o cliente " + username + ".");
        }
        resumeStages(user.getInstitution().resetClientWindow(user));
    }

    // nova janela só desta instituição
    public void startNewInstitutionWindow(String name) throws IOException {
        Institution institution;
        accountsLock.lock();
        try {
            institution = institutions.get(name);
        } finally {
            accountsLock.unlock();
        }
        if (institution == null) {
            throw new IOException("não existe a instituição " + name + ".");
        }
        resumeStages(institution.resetInstitutionWindow());
    }

    // null se nunca houve agentes deste tipo
    private StageTypeQueue findQueue(String stageType) {
        queuesLock.lock();
        try {
            return stageQueues.get(stageType);
        } finally {
            queuesLock.unlock();
        }
    }

    // acaba a tarefa com erro, se já tiver acabado não faz nada
    // as etapas que já estão nos agentes acabam mas ignoramos o output
    public void cancelTask(Task task, String reason) {
        resumeStages(abortTask(task, reason));
    }

    // igual ao cancelTask mas só devolve as etapas que ficaram desbloqueadas,
    // quem chama é que as mete na fila
    private List<Stage> abortTask(Task task, String reason) {
        List<Stage> freed = new ArrayList<>();
        if (!task.finish()) {
            return freed;
        }
        Institution institution = task.getUser().getInstitution();
        // tirar primeiro as bloqueadas, senão apanhavam os tokens que vamos devolver
        for (Stage stage : task.getStages()) {
            institution.removeBlocked(stage);
        }
        for (Stage stage : task.getStages()) {
            if (findQueue(stage.getStageType()).removeReady(stage)) {
                freed.addAll(institution.releaseReservation(stage));
            }
        }
        sendTaskError(task, reason);
        return freed;
    }

    private void sendTaskResult(Task task, List<String> output) {
        try {
            byte[] payload = Message.encodeStringList(output);
            task.getOwner().enqueueTaskResponse(
                    new Message(task.getRequestId(), MessageType.RESPONSE_OK, payload));
        } catch (IOException ignored) {
        }
    }

    private void sendTaskError(Task task, String reason) {
        try {
            byte[] payload = Message.encodeString(reason);
            task.getOwner().enqueueTaskResponse(
                    new Message(task.getRequestId(), MessageType.RESPONSE_ERROR, payload));
        } catch (IOException ignored) {
        }
    }

    // os 3 métodos a seguir são chamados pelos AgentWorkers

    // antes de mandar a etapa ao agente gasta os tokens reservados
    // se a tarefa foi cancelada devolve os tokens e dá false
    public boolean stageSent(Stage stage) {
        Institution institution = stage.getTask().getUser().getInstitution();
        if (stage.getTask().isFinished()) {
            resumeStages(institution.releaseReservation(stage));
            return false;
        }
        institution.commitConsumption(stage);
        return true;
    }

    // a etapa acabou, começa as que estavam à espera dela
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

    // já não há agentes deste tipo, as tarefas que precisam dele dão erro
    public void cancelTasksOfType(String stageType) {
        for (ClientSession session : getActiveSessions()) {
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
        int tokenCostT = args.length > 5 ? Integer.parseInt(args[5]) : 1;
        int limitLC = args.length > 6 ? Integer.parseInt(args[6]) : 100;
        int limitLI = args.length > 7 ? Integer.parseInt(args[7]) : 150;
        new CoordinatorServer(port, queueLimit, adminPassword, agentReconnectTimeoutMs, maxTasksInProgress,
                tokenCostT, limitLC, limitLI).start();
    }
}
