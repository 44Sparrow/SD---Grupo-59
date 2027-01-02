import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.locks.ReentrantLock;

// uma tarefa que está a correr e as suas etapas
public class Task {
    private final int requestId;
    private final ClientSession owner;
    private final User user; // quem paga os tokens
    private final List<Stage> stages = new ArrayList<>();
    private Stage entryStage;

    private final ReentrantLock taskLock = new ReentrantLock();
    private boolean finished = false;
    private int blockedCount = 0; // etapas bloqueadas por falta de tokens

    // o grafo já vem validado
    public Task(int requestId, ClientSession owner, Graph graph, List<String> input) {
        this.requestId = requestId;
        this.owner = owner;
        this.user = owner.getUser();

        Map<String, Integer> predecessors = graph.countPredecessors();
        Map<String, Stage> byId = new HashMap<>();
        for (String id : graph.getNodes().keySet()) {
            Stage stage = new Stage(id, graph.getNodes().get(id), this, predecessors.get(id));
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

    public User getUser() {
        return user;
    }

    public List<Stage> getStages() {
        return stages;
    }

    public Stage getEntryStage() {
        return entryStage;
    }

    // passa o output às etapas seguintes e devolve as que já podem começar
    // se a tarefa foi cancelada ignora o output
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

    // só avisamos o cliente na primeira etapa que bloqueia
    public void onStageBlocked() {
        taskLock.lock();
        try {
            blockedCount++;
            if (blockedCount == 1 && !finished) {
                notifyOwner(MessageType.NOTIFY_TASK_BLOCKED);
            }
        } finally {
            taskLock.unlock();
        }
    }

    // só avisamos quando já não houver nenhuma bloqueada
    // pode ser chamado antes do onStageBlocked, aí o contador vai a -1 e volta a 0 sem avisos
    public void onStageResumed() {
        taskLock.lock();
        try {
            blockedCount--;
            if (blockedCount == 0 && !finished) {
                notifyOwner(MessageType.NOTIFY_TASK_RESUMED);
            }
        } finally {
            taskLock.unlock();
        }
    }

    // chamar com o lock da tarefa, para os avisos irem por ordem e antes da resposta
    // isto só mete na fila, quem envia é a thread de escrita
    private void notifyOwner(MessageType type) {
        owner.enqueueTaskResponse(new Message(requestId, type, null));
    }

    // se ainda falta alguma etapa deste tipo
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

    // estado da tarefa em texto
    public String describe() {
        taskLock.lock();
        try {
            int done = 0;
            for (Stage stage : stages) {
                if (stage.isCompleted()) {
                    done++;
                }
            }
            String state = "em curso";
            if (finished) {
                state = "terminada, resposta a ser enviada";
            } else if (blockedCount > 0) {
                state = "bloqueada por falta de tokens";
            }
            return "Tarefa " + requestId + ": " + state + ", " + done + " de " + stages.size() + " etapas";
        } finally {
            taskLock.unlock();
        }
    }

    // conta as etapas à espera de outras, por tipo
    public void countWaiting(Map<String, Integer> countByType) {
        taskLock.lock();
        try {
            if (finished) {
                return; // foi cancelada, já não vão correr
            }
            for (Stage stage : stages) {
                if (stage.isWaiting()) {
                    String type = stage.getStageType();
                    countByType.put(type, countByType.getOrDefault(type, 0) + 1);
                }
            }
        } finally {
            taskLock.unlock();
        }
    }

    // só dá true à primeira, para não mandar duas respostas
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
