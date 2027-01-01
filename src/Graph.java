import java.io.IOException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Queue;

// Grafo dirigido, em que cada nó tem um identificador e uma etiqueta.
//
// Exemplo:
//
//              +--> b (Y) --+
//   a (X) -----+            +--> d (X)
//              +--> c (Z) --+
//
//   nodes      = { a=X, b=Y, c=Z, d=X }
//   successors = { a=[b, c], b=[d], c=[d], d=[] }
public class Graph {
    // Identificador do nó -> etiqueta. Vários nós podem ter a mesma etiqueta.
    private final Map<String, String> nodes = new HashMap<>();

    // Identificador do nó -> nós para onde tem uma aresta.
    private final Map<String, List<String>> successors = new HashMap<>();

    // Acrescenta um nó, ainda sem arestas.
    public void addNode(String id, String label) throws IOException {
        if (nodes.containsKey(id)) {
            throw new IOException("Nó repetido: " + id);
        }
        nodes.put(id, label);
        successors.put(id, new ArrayList<>());
    }

    // Acrescenta uma aresta entre dois nós que já existem.
    public void addEdge(String from, String to) throws IOException {
        if (!nodes.containsKey(from) || !nodes.containsKey(to)) {
            throw new IOException("Aresta com um nó que não existe: " + from + " -> " + to);
        }
        if (successors.get(from).contains(to)) {
            throw new IOException("Aresta repetida: " + from + " -> " + to);
        }
        successors.get(from).add(to);
    }

    public Map<String, String> getNodes() {
        return nodes;
    }

    public List<String> getSuccessors(String id) {
        return successors.get(id);
    }

    // Número de predecessores de cada nó. No exemplo: a=0, b=1, c=1, d=2.
    public Map<String, Integer> countPredecessors() {
        Map<String, Integer> counts = new HashMap<>();
        // Começam todos a 0, para os nós sem predecessores também ficarem no mapa.
        for (String id : nodes.keySet()) {
            counts.put(id, 0);
        }
        for (List<String> nexts : successors.values()) {
            for (String next : nexts) {
                counts.put(next, counts.get(next) + 1);
            }
        }
        return counts;
    }

    // Lança IOException se o grafo tiver ciclos ou se não tiver exatamente uma entrada
    // (nó sem predecessores) e uma saída (nó sem sucessores).
    public void validate() throws IOException {
        Map<String, Integer> missing = countPredecessors(); // predecessores por visitar
        Queue<String> ready = new ArrayDeque<>();           // nós que já podem ser visitados
        int exits = 0;

        for (String id : nodes.keySet()) {
            if (missing.get(id) == 0) {
                ready.add(id);
            }
            if (successors.get(id).isEmpty()) {
                exits++;
            }
        }
        if (ready.size() != 1) {
            throw new IOException("O grafo deve ter um nó de entrada, mas tem " + ready.size() + ".");
        }
        if (exits != 1) {
            throw new IOException("O grafo deve ter um nó de saída, mas tem " + exits + ".");
        }

        // Ordenação topológica: um nó só é visitado depois de todos os seus predecessores.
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

        // Os nós de um ciclo esperam uns pelos outros e nunca chegam a ser visitados.
        if (visited != nodes.size()) {
            throw new IOException("O grafo tem um ciclo.");
        }
    }
}
