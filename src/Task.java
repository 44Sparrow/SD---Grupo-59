import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.locks.ReentrantLock;

// Uma tarefa em curso: as etapas do grafo e o que falta para cada uma arrancar.
public class Task {
    private final int requestId;
    private final ClientSession owner;
    private final List<Stage> stages = new ArrayList<>();
    private Stage entryStage;

    private final ReentrantLock taskLock = new ReentrantLock();
    private boolean finished = false;

    // O grafo já tem de estar validado.
    public Task(int requestId, ClientSession owner, Graph graph, List<String> input) {
        this.requestId = requestId;
        this.owner = owner;

        Map<String, Integer> predecessors = graph.countPredecessors();
        Map<String, Stage> byId = new HashMap<>();
        for (String id : graph.getStages().keySet()) {
            Stage stage = new Stage(id, graph.getStages().get(id), this, predecessors.get(id));
            byId.put(id, stage);
            stages.add(stage);
            if (predecessors.get(id) == 0) {
                entryStage = stage;
            }
        }
        for (Stage stage : stages) {
            for (String next : graph.getSuccessors(stage.getStageId())) {
                stage.getSuccessors().add(byId.get(next));
            }
        }
        entryStage.getCollectedInputs().addAll(input);
    }

    public int getRequestId() {
        return requestId;
    }

    public ClientSession getOwner() {
        return owner;
    }

    public List<Stage> getStages() {
        return stages;
    }

    public Stage getEntryStage() {
        return entryStage;
    }

    // Entrega o output às sucessoras e devolve as que ficaram prontas.
    // Se a tarefa já acabou (foi cancelada), o output é ignorado.
    public List<Stage> onStageCompleted(Stage stage, List<String> output) {
        List<Stage> ready = new ArrayList<>();
        taskLock.lock();
        try {
            if (finished) {
                return ready;
            }
            stage.markCompleted();
            for (Stage next : stage.getSuccessors()) {
                if (next.addInput(output)) {
                    ready.add(next);
                }
            }
            return ready;
        } finally {
            taskLock.unlock();
        }
    }

    // Se ainda falta executar alguma etapa deste tipo.
    public boolean needsType(String stageType) {
        taskLock.lock();
        try {
            for (Stage stage : stages) {
                if (!stage.isCompleted() && stage.getStageType().equals(stageType)) {
                    return true;
                }
            }
            return false;
        } finally {
            taskLock.unlock();
        }
    }

    // Só devolve true à primeira thread que a chama, para o cliente receber uma única resposta.
    public boolean finish() {
        taskLock.lock();
        try {
            if (finished) {
                return false;
            }
            finished = true;
            return true;
        } finally {
            taskLock.unlock();
        }
    }

    public boolean isFinished() {
        taskLock.lock();
        try {
            return finished;
        } finally {
            taskLock.unlock();
        }
    }
}
