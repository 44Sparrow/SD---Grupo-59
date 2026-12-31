import java.io.IOException;
import java.util.List;

// Uma thread por ligação a um agente: tira uma etapa da fila, executa-a no agente e repete.
public class AgentWorker implements Runnable {
    private static final long RETRY_MS = 1000;

    private final CoordinatorServer server;
    private final StageTypeQueue queue;
    private final AgentInfo agent;
    private AgentStub stub;

    // Lança IOException se o agente não estiver a correr.
    public AgentWorker(CoordinatorServer server, StageTypeQueue queue, AgentInfo agent) throws IOException {
        this.server = server;
        this.queue = queue;
        this.agent = agent;
        this.stub = new AgentStub(agent.host, agent.port);
    }

    @Override
    public void run() {
        try {
            // Espera por uma etapa. Só recebe null quando o agente está a ser removido.
            Stage stage = queue.dequeueReady(agent);
            while (stage != null) {
                runStage(stage);
                stage = queue.dequeueReady(agent);
            }

            stub.close();
            if (queue.onWorkerExited(agent)) {
                // Era o último agente deste tipo: as tarefas que precisam dele dão erro.
                server.cancelTasksOfType(queue.getStageType());
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private void runStage(Stage stage) throws InterruptedException {
        if (!server.stageSent(stage)) {
            return; // A tarefa foi cancelada enquanto a etapa estava na fila.
        }

        List<String> output;
        try {
            output = stub.execute(stage.getCollectedInputs());
        } catch (IOException e) {
            // A ligação caiu: a etapa volta à fila, para outra ligação a poder executar.
            queue.enqueueReady(stage);
            if (!tryReconnect()) {
                // O agente não voltou a tempo: é removido, sem administrador para avisar.
                queue.startRemoval(agent, null, 0);
            }
            return;
        }
        server.stageCompleted(stage, output);
    }

    // Tenta religar até acabar o prazo definido no servidor.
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
