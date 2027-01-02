import java.util.ArrayList;
import java.util.List;

// uma etapa de uma tarefa, usa o lock da tarefa
// depois de estar pronta já ninguém mexe nos inputs, o worker pode ler sem lock
public class Stage {
    private final String stageId;
    private final String stageType;
    private final Task task;
    private final List<Stage> successors = new ArrayList<>();
    private final List<String> collectedInputs = new ArrayList<>();

    private int pendingPredecessors; // quantas etapas faltam acabar antes desta
    private boolean completed = false;
    boolean tokensCommitted = false; // se já pagou, usa o lock da instituição

    public Stage(String stageId, String stageType, Task task, int pendingPredecessors) {
        this.stageId = stageId;
        this.stageType = stageType;
        this.task = task;
        this.pendingPredecessors = pendingPredecessors;
    }

    public String getStageId() {
        return stageId;
    }

    public String getStageType() {
        return stageType;
    }

    public Task getTask() {
        return task;
    }

    public List<Stage> getSuccessors() {
        return successors;
    }

    public List<String> getCollectedInputs() {
        return collectedInputs;
    }

    // a última etapa não tem sucessoras
    public boolean isExit() {
        return successors.isEmpty();
    }

    // daqui para baixo é preciso ter o lock da tarefa

    // junta o output de uma etapa anterior, true se já não falta nenhuma
    boolean addInput(List<String> data) {
        collectedInputs.addAll(data);
        pendingPredecessors--;
        return pendingPredecessors == 0;
    }

    // ainda está à espera de outras etapas
    boolean isWaiting() {
        return pendingPredecessors > 0;
    }

    boolean isCompleted() {
        return completed;
    }

    void markCompleted() {
        completed = true;
    }
}
