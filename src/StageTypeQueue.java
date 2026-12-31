import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

// As etapas prontas de um tipo e os agentes que as executam.
// Os workers desses agentes tiram daqui o trabalho.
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

    // Põe uma etapa na fila e acorda um só worker. Devolve false se não houver agentes.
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

    // Tira a etapa mais antiga. Se a fila estiver vazia, dorme até chegar uma.
    // Devolve null se o agente estiver a ser removido.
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

    // Para cancelar uma tarefa. Devolve false se a etapa já não estava na fila.
    public boolean removeReady(Stage stage) {
        lock.lock();
        try {
            return readyQueue.remove(stage);
        } finally {
            lock.unlock();
        }
    }

    // Chama-se antes de arrancar os workers do agente.
    public void addAgent(AgentInfo agent) {
        lock.lock();
        try {
            agents.add(agent);
        } finally {
            lock.unlock();
        }
    }

    // Não conta com os agentes que estão a ser removidos. Devolve null se não encontrar.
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

    // Os agentes deste tipo, em texto.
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

    // A partir daqui, os workers deste agente não recebem mais etapas.
    // Devolve false se o agente já estava a ser removido.
    public boolean startRemoval(AgentInfo agent, ClientSession admin, int reqId) {
        lock.lock();
        try {
            if (agent.status == AgentStatus.REMOVING) {
                return false;
            }
            agent.status = AgentStatus.REMOVING;
            agent.removeRequester = admin;
            agent.removeRequestId = reqId;
            // Acorda todos, porque os workers dos vários agentes esperam na mesma condição.
            stageAvailable.signalAll();
            return true;
        } finally {
            lock.unlock();
        }
    }

    // Cada worker avisa que terminou. O último retira o agente e confirma a remoção a quem a pediu.
    // Devolve true se o tipo ficou sem agentes.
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

        // Fora do lock, porque o enqueue pode ficar à espera.
        if (agent.removeRequester != null) {
            agent.removeRequester.enqueue(
                    new Protocolo.Message(agent.removeRequestId, Protocolo.MessageType.RESPONSE_OK, null));
        }
        return noAgentsLeft;
    }
}
