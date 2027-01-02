import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.locks.ReentrantLock;

// Uma tarefa em curso: as etapas do grafo e o que falta para cada uma arrancar.
public class Task {
    private final int requestId;
    private final ClientSession owner;
    private final User user; // quem paga os tokens
    private final List<Stage> stages = new ArrayList<>();
    private Stage entryStage;

    private final ReentrantLock taskLock = new ReentrantLock();
    private boolean finished = false;
    private int blockedCount = 0; // etapas bloqueadas por falta de tokens

    // O grafo já tem de estar validado.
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

    // Uma etapa ficou bloqueada. O cliente só é avisado na primeira.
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

    // Uma etapa deixou de estar bloqueada. O cliente só é avisado quando já não resta nenhuma.
    // Pode ser chamado antes do onStageBlocked da mesma etapa, se a nova janela começar nesse instante.
    // O contador passa então por -1 e volta a 0, sem avisos.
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

    // Chama-se com o lock da tarefa, para os avisos seguirem pela ordem certa e nunca depois da resposta.
    // Só põe a mensagem na fila de saída: quem escreve no socket é a thread de escrita do cliente.
    private void notifyOwner(MessageType type) {
        owner.enqueueTaskResponse(new Message(requestId, type, null));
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

    // O número, o estado e o progresso da tarefa, em texto.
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

    // Soma a cada tipo as etapas desta tarefa que ainda esperam por outras.
    public void countWaiting(Map<String, Integer> countByType) {
        taskLock.lock();
        try {
            if (finished) {
                return; // Foi cancelada: as que faltavam já não vão correr.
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
