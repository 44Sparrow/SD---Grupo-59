import java.io.IOException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Queue;

// grafo dirigido, cada nó tem um id e uma etiqueta
//
//              +--> b (Y) --+
//   a (X) -----+            +--> d (X)
//              +--> c (Z) --+
//
//   nodes      = { a=X, b=Y, c=Z, d=X }
//   successors = { a=[b, c], b=[d], c=[d], d=[] }
public class Graph {
    // id -> etiqueta, pode haver etiquetas repetidas
    private final Map<String, String> nodes = new HashMap<>();

    // id -> nós a seguir
    private final Map<String, List<String>> successors = new HashMap<>();

    // novo nó sem arestas
    public void addNode(String id, String label) throws IOException {
        if (nodes.containsKey(id)) {
            throw new IOException("Nó repetido: " + id);
        }
        nodes.put(id, label);
        successors.put(id, new ArrayList<>());
    }

    // liga dois nós que já existem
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

    // quantos predecessores tem cada nó, no exemplo: a=0, b=1, c=1, d=2
    public Map<String, Integer> countPredecessors() {
        Map<String, Integer> counts = new HashMap<>();
        // começa tudo a 0 para os nós sem predecessores também aparecerem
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

    // dá IOException se houver ciclos ou se não houver só uma entrada e uma saída
    public void validate() throws IOException {
        Map<String, Integer> missing = countPredecessors(); // predecessores que faltam visitar
        Queue<String> ready = new ArrayDeque<>();           // nós que já podemos visitar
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

        // só visitamos um nó depois de visitar os predecessores todos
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

        // se houver um ciclo os nós dele nunca são visitados
        if (visited != nodes.size()) {
            throw new IOException("O grafo tem um ciclo.");
        }
    }
}
