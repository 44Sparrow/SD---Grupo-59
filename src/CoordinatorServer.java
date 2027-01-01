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
        // A conta do administrador já existe, por isso ninguém se pode registar com esse nome.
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

    // Cria a conta e, se for o primeiro cliente da instituição, também a instituição.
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

    // Devolve null se o utilizador não existir ou a password estiver errada.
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
        User user = session.getUser();
        if (user != null) {
            clientsLock.lock();
            try {
                activeClients.remove(user.getUsername(), session);
            } finally {
                clientsLock.unlock();
            }
        }
        // Ninguém vai receber os resultados destas tarefas.
        for (Task task : session.getTasks()) {
            cancelTask(task, "O cliente desligou-se.");
        }
    }

    // O que o cliente pode ver: os seus tokens, os da sua instituição e as suas tarefas em curso.
    public List<String> getClientState(ClientSession session) {
        User user = session.getUser();
        List<String> state = new ArrayList<>();
        state.add("Utilizador: " + user.getUsername());
        if (!isAdmin(user.getUsername())) { // O administrador não tem tokens nem instituição.
            state.addAll(user.getInstitution().getUsage(user));
        }
        for (Task task : session.getTasks()) {
            state.add(task.describe());
        }
        return state;
    }

    // O que o administrador pode ver: os agentes, as etapas de cada tipo, e os tokens e tarefas de todos.
    // Copia uma zona de cada vez, sem parar o servidor.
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

        // Quantas etapas de cada tipo esperam por outras e quantas estão bloqueadas.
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

    // Cópia, para se poder percorrer sem o lock.
    private List<ClientSession> getActiveSessions() {
        clientsLock.lock();
        try {
            return new ArrayList<>(activeClients.values());
        } finally {
            clientsLock.unlock();
        }
    }

    // Abre n ligações ao agente, cada uma com o seu worker. Lança IOException se não conseguir ligar.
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
            queue = stageQueues.computeIfAbsent(stageType, StageTypeQueue::new);
        } finally {
            queuesLock.unlock();
        }
        if (queue.findAgent(host, port) != null) {
            throw new IOException("esse agente já está registado.");
        }

        // Primeiro abrem-se as ligações todas, para não registar um agente que não responde.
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

    // Aceita a tarefa e arranca a primeira etapa. Lança IOException se for recusada.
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
        // Primeiro fica registada e só depois arranca, para poder ser cancelada em qualquer momento.
        if (!session.addTask(task)) {
            throw new IOException("já tem o máximo de tarefas em curso.");
        }
        dispatchStage(task.getEntryStage());
    }

    // Trata uma etapa que já pode ser executada: se houver tokens vai para a fila, senão fica bloqueada.
    public void dispatchStage(Stage stage) {
        Task task = stage.getTask();
        Institution institution = task.getUser().getInstitution();
        if (institution.tryReserve(stage)) {
            resumeStages(enqueueReserved(stage));
            return;
        }
        task.onStageBlocked();
        if (task.isFinished()) {
            // A tarefa foi cancelada entretanto e pode já não ter visto esta etapa na lista.
            institution.removeBlocked(stage);
        }
    }

    // Põe na fila etapas que estavam bloqueadas e que já têm os tokens reservados.
    // Pôr uma na fila pode libertar outras (se a tarefa dela tiver sido cancelada), e por isso
    // há aqui uma lista do que falta tratar.
    public void resumeStages(List<Stage> stages) {
        Queue<Stage> pending = new ArrayDeque<>(stages);
        while (!pending.isEmpty()) {
            Stage stage = pending.remove();
            stage.getTask().onStageResumed();
            pending.addAll(enqueueReserved(stage));
        }
    }

    // Põe na fila do seu tipo uma etapa com tokens reservados. Se já não for para executar, devolve
    // os tokens. O resultado são as etapas bloqueadas que ficaram com eles.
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
            // A tarefa foi cancelada antes de a etapa chegar à fila.
            return institution.releaseReservation(stage);
        }
        return List.of();
    }

    // Nova janela só para este cliente. Lança IOException se não existir.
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

    // Nova janela só para esta instituição. Lança IOException se não existir.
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
        resumeStages(abortTask(task, reason));
    }

    // Faz o trabalho do cancelTask, mas só devolve as etapas de outras tarefas que ficaram com os
    // tokens desta, em vez de as pôr logo na fila.
    private List<Stage> abortTask(Task task, String reason) {
        List<Stage> freed = new ArrayList<>();
        if (!task.finish()) {
            return freed;
        }
        Institution institution = task.getUser().getInstitution();
        // Primeiro as bloqueadas, para não ficarem com os tokens que se devolvem a seguir.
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
        } catch (IOException e) {
            sendTaskError(task, "Não foi possível enviar o resultado.");
        }
    }

    private void sendTaskError(Task task, String reason) {
        byte[] payload;
        try {
            payload = Message.encodeString(reason);
        } catch (IOException e) {
            payload = null; // Texto demasiado comprido: segue o erro sem explicação.
        }
        task.getOwner().enqueueTaskResponse(
                new Message(task.getRequestId(), MessageType.RESPONSE_ERROR, payload));
    }

    // Os AgentWorkers chamam os três métodos seguintes.

    // Chama-se antes de enviar a etapa ao agente: gasta os tokens reservados.
    // Se a tarefa já foi cancelada, devolve-os e o resultado é false.
    public boolean stageSent(Stage stage) {
        Institution institution = stage.getTask().getUser().getInstitution();
        if (stage.getTask().isFinished()) {
            resumeStages(institution.releaseReservation(stage));
            return false;
        }
        institution.commitConsumption(stage);
        return true;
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
