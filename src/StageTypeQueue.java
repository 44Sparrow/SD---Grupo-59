import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

// fila das etapas prontas de um tipo e os agentes desse tipo
// é daqui que os workers tiram as etapas
public class StageTypeQueue {
    private final String stageType;
    private final ReentrantLock lock = new ReentrantLock();
    private final Condition stageAvailable = lock.newCondition();
    private final Queue<Stage> readyQueue = new ArrayDeque<>();
    private final List<AgentInfo> agents = new ArrayList<>();

    public StageTypeQueue(String stageType) {
        this.stageType = stageType;
    }

    public String getStageType() {
        return stageType;
    }

    public boolean hasAgents() {
        lock.lock();
        try {
            return !agents.isEmpty();
        } finally {
            lock.unlock();
        }
    }

    // mete na fila e acorda um worker, false se não houver agentes
    public boolean enqueueReady(Stage stage) {
        lock.lock();
        try {
            if (agents.isEmpty()) {
                return false;
            }
            readyQueue.add(stage);
            stageAvailable.signal();
            return true;
        } finally {
            lock.unlock();
        }
    }

    // tira a etapa mais antiga, se não houver nenhuma fica à espera
    // null se o agente estiver a ser removido
    public Stage dequeueReady(AgentInfo agent) throws InterruptedException {
        lock.lock();
        try {
            agent.busyConnections--;
            while (readyQueue.isEmpty() && agent.status != AgentStatus.REMOVING) {
                stageAvailable.await();
            }
            if (agent.status == AgentStatus.REMOVING) {
                return null;
            }
            agent.busyConnections++;
            return readyQueue.remove();
        } finally {
            lock.unlock();
        }
    }

    // usado quando se cancela uma tarefa, false se já não estava na fila
    public boolean removeReady(Stage stage) {
        lock.lock();
        try {
            return readyQueue.remove(stage);
        } finally {
            lock.unlock();
        }
    }

    // tem de ser chamado antes de começar os workers
    public void addAgent(AgentInfo agent) {
        lock.lock();
        try {
            agents.add(agent);
        } finally {
            lock.unlock();
        }
    }

    // null se não existir, não conta com os que estão a ser removidos
    public AgentInfo findAgent(String host, int port) {
        lock.lock();
        try {
            for (AgentInfo agent : agents) {
                if (agent.host.equals(host) && agent.port == port && agent.status == AgentStatus.ACTIVE) {
                    return agent;
                }
            }
            return null;
        } finally {
            lock.unlock();
        }
    }

    // estado dos agentes para o admin
    public List<String> describeAgents() {
        List<String> state = new ArrayList<>();
        lock.lock();
        try {
            for (AgentInfo agent : agents) {
                String status = agent.status == AgentStatus.ACTIVE ? "ativo" : "em remoção";
                state.add("Agente " + stageType + " em " + agent.host + ":" + agent.port + ": " + status + ", "
                        + agent.busyConnections + " de " + agent.maxConcurrencyN + " ligações ocupadas");
            }
            return state;
        } finally {
            lock.unlock();
        }
    }

    public int countReady() {
        lock.lock();
        try {
            return readyQueue.size();
        } finally {
            lock.unlock();
        }
    }

    // o agente deixa de receber etapas, false se já estava a ser removido
    public boolean startRemoval(AgentInfo agent, ClientSession admin, int reqId) {
        lock.lock();
        try {
            if (agent.status == AgentStatus.REMOVING) {
                return false;
            }
            agent.status = AgentStatus.REMOVING;
            agent.removeRequester = admin;
            agent.removeRequestId = reqId;
            // signalAll porque os workers de todos os agentes esperam na mesma condition
            stageAvailable.signalAll();
            return true;
        } finally {
            lock.unlock();
        }
    }

    // o último worker a sair tira o agente e avisa o admin
    // true se já não houver agentes deste tipo
    public boolean onWorkerExited(AgentInfo agent) throws InterruptedException {
        boolean noAgentsLeft;
        lock.lock();
        try {
            agent.runningWorkers--;
            if (agent.runningWorkers > 0) {
                return false;
            }
            agents.remove(agent);
            noAgentsLeft = agents.isEmpty();
        } finally {
            lock.unlock();
        }

        // fora do lock porque o enqueue pode ficar à espera
        if (agent.removeRequester != null) {
            agent.removeRequester.enqueue(
                    new Message(agent.removeRequestId, MessageType.RESPONSE_OK, null));
        }
        return noAgentsLeft;
    }
}
