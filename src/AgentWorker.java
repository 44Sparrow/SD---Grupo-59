import java.io.IOException;
import java.util.List;

// thread de uma ligação a um agente, vai buscando etapas à fila e executa-as
public class AgentWorker implements Runnable {
    private static final long RETRY_MS = 1000;

    private final CoordinatorServer server;
    private final StageTypeQueue queue;
    private final AgentInfo agent;
    private AgentStub stub;

    // dá IOException se o agente não estiver ligado
    public AgentWorker(CoordinatorServer server, StageTypeQueue queue, AgentInfo agent) throws IOException {
        this.server = server;
        this.queue = queue;
        this.agent = agent;
        this.stub = new AgentStub(agent.host, agent.port);
    }

    @Override
    public void run() {
        try {
            // só vem null quando o agente está a ser removido
            Stage stage = queue.dequeueReady(agent);
            while (stage != null) {
                runStage(stage);
                stage = queue.dequeueReady(agent);
            }

            stub.close();
            if (queue.onWorkerExited(agent)) {
                // já não há agentes deste tipo, cancelamos as tarefas que precisam dele
                server.cancelTasksOfType(queue.getStageType());
            }
        } catch (InterruptedException e) {
        }
    }

    private void runStage(Stage stage) throws InterruptedException {
        if (!server.stageSent(stage)) {
            return; // a tarefa foi cancelada entretanto
        }

        List<String> output;
        try {
            output = stub.execute(stage.getCollectedInputs());
        } catch (IOException e) {
            // a ligação foi abaixo, a etapa volta para a fila
            queue.enqueueReady(stage);
            if (!tryReconnect()) {
                // o agente não voltou, removemos
                queue.startRemoval(agent, null, 0);
            }
            return;
        }
        server.stageCompleted(stage, output);
    }

    // vai tentando ligar outra vez até passar o tempo limite
    private boolean tryReconnect() throws InterruptedException {
        stub.close();
        long deadline = System.currentTimeMillis() + server.getAgentReconnectTimeoutMs();
        while (System.currentTimeMillis() < deadline) {
            try {
                stub = new AgentStub(agent.host, agent.port);
                return true;
            } catch (IOException e) {
                Thread.sleep(RETRY_MS);
            }
        }
        return false;
    }
}
