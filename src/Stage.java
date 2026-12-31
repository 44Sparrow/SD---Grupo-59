import java.util.ArrayList;
import java.util.List;

// Uma etapa de uma tarefa.
// O contador e os inputs só mudam dentro do lock da tarefa. Quando a etapa fica pronta,
// já ninguém lhe acrescenta inputs, por isso o worker pode lê-los sem lock.
public class Stage {
    private final String stageId;
    private final String stageType;
    private final Task task;
    private final List<Stage> successors = new ArrayList<>();
    private final List<String> collectedInputs = new ArrayList<>();

    private int pendingPredecessors; // etapas que ainda têm de acabar antes desta
    private boolean completed = false;
    boolean tokensCommitted = false; // se já pagou os tokens; protegido pelo lock da instituição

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

    // A etapa de saída é a única sem sucessoras.
    public boolean isExit() {
        return successors.isEmpty();
    }

    // Os métodos seguintes chamam-se com o lock da tarefa.

    // Recebe o output de uma predecessora. Devolve true se era a última que faltava.
    boolean addInput(List<String> data) {
        collectedInputs.addAll(data);
        pendingPredecessors--;
        return pendingPredecessors == 0;
    }

    // Se ainda espera pelo output de outras etapas.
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
