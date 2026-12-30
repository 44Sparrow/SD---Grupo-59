import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Queue;

// Grafo de uma tarefa: as etapas e as ligações entre elas.
// Só descreve e valida o grafo, não executa as etapas.
//
// Exemplo do enunciado:
//
//               +--> b (B) --+
//   a1 (A) -----+            +--> a2 (A)
//               +--> c (C) --+
//
//   stages     = { a1=A, b=B, c=C, a2=A }
//   successors = { a1=[b, c], b=[a2], c=[a2], a2=[] }
public class Graph {
    // Identificador da etapa -> tipo.
    // O identificador é preciso porque o mesmo tipo pode aparecer várias vezes.
    private final Map<String, String> stages = new HashMap<>();

    // Identificador da etapa -> etapas que recebem o seu output.
    private final Map<String, List<String>> successors = new HashMap<>();

    // Acrescenta uma etapa, ainda sem ligações.
    public void addStage(String id, String type) {
        if (stages.containsKey(id)) {
            throw new IllegalArgumentException("Etapa repetida: " + id);
        }
        stages.put(id, type);
        successors.put(id, new ArrayList<>());
    }

    // Liga duas etapas que já existem: o output de "from" passa a ser input de "to".
    public void addLink(String from, String to) {
        if (!stages.containsKey(from) || !stages.containsKey(to)) {
            throw new IllegalArgumentException("Ligação a uma etapa que não existe: " + from + " -> " + to);
        }
        if (successors.get(from).contains(to)) {
            throw new IllegalArgumentException("Ligação repetida: " + from + " -> " + to);
        }
        successors.get(from).add(to);
    }

    public Map<String, String> getStages() {
        return stages;
    }

    public List<String> getSuccessors(String id) {
        return successors.get(id);
    }

    // Para cada etapa, quantas têm de acabar antes de ela poder arrancar.
    // No exemplo: a1=0, b=1, c=1, a2=2.
    public Map<String, Integer> countPredecessors() {
        Map<String, Integer> counts = new HashMap<>();
        // Começam todas a 0, para a etapa de entrada também ficar no mapa.
        for (String id : stages.keySet()) {
            counts.put(id, 0);
        }
        // Cada vez que uma etapa é sucessora de outra, tem mais uma predecessora.
        for (List<String> nexts : successors.values()) {
            for (String next : nexts) {
                counts.put(next, counts.get(next) + 1);
            }
        }
        return counts;
    }

    // Lança IllegalArgumentException se o grafo não tiver exatamente uma entrada
    // e uma saída, ou se tiver ciclos.
    // Não verifica se os tipos têm agentes registados, porque só o servidor sabe isso.
    public void validate() {
        Map<String, Integer> missing = countPredecessors(); // predecessoras que ainda não acabaram
        Queue<String> ready = new ArrayDeque<>();           // etapas que já podem arrancar
        int exits = 0;

        // A entrada é a etapa sem predecessoras e a saída é a etapa sem sucessoras.
        for (String id : stages.keySet()) {
            if (missing.get(id) == 0) {
                ready.add(id);
            }
            if (successors.get(id).isEmpty()) {
                exits++;
            }
        }
        if (ready.size() != 1) {
            throw new IllegalArgumentException("O grafo deve ter uma etapa de entrada, mas tem " + ready.size() + ".");
        }
        if (exits != 1) {
            throw new IllegalArgumentException("O grafo deve ter uma etapa de saída, mas tem " + exits + ".");
        }

        // Procura ciclos simulando a execução a partir da entrada: quando uma etapa acaba,
        // cada sucessora tem menos uma predecessora em falta, e fica pronta quando chega a 0.
        int visited = 0;
        while (!ready.isEmpty()) {
            String id = ready.remove();
            visited++;
            for (String next : successors.get(id)) {
                missing.put(next, missing.get(next) - 1);
                if (missing.get(next) == 0) {
                    ready.add(next);
                }
            }
        }

        // As etapas de um ciclo esperam umas pelas outras e nunca ficam prontas.
        // Por isso, se alguma ficou por visitar, há um ciclo.
        if (visited != stages.size()) {
            throw new IllegalArgumentException("O grafo tem um ciclo.");
        }
    }
}
