import java.util.List;

// Antes, lançar o servidor e um agente de cada tipo:
//   java -jar agent.jar A 15001 2
//   java -jar agent.jar B 15002 2
//   java -jar agent.jar C 15003 2
public class TesteTarefas {
    public static void main(String[] args) throws Exception {
        String host = args.length > 0 ? args[0] : "127.0.0.1";
        int port = args.length > 1 ? Integer.parseInt(args[1]) : 12345;

        ClientStub admin = new ClientStub();
        admin.connect(host, port, null);
        ClientStub client = new ClientStub();
        client.connect(host, port, null);

        try {
            admin.login("admin", "admin");
            addAgent(admin, "A", 15001);
            addAgent(admin, "B", 15002);
            addAgent(admin, "C", 15003);

            try {
                client.register("rui", "1234", "uminho");
            } catch (Exception e) {
                System.out.println("(o rui já estava registado)");
            }
            client.login("rui", "1234");

            // 1) Uma só etapa
            Graph simple = new Graph();
            simple.addStage("a", "A");
            submit(client, "uma etapa", simple);

            // 2) O exemplo do enunciado: a1 -> (b e c) -> a2
            Graph diamond = new Graph();
            diamond.addStage("a1", "A");
            diamond.addStage("b", "B");
            diamond.addStage("c", "C");
            diamond.addStage("a2", "A");
            diamond.addLink("a1", "b");
            diamond.addLink("a1", "c");
            diamond.addLink("b", "a2");
            diamond.addLink("c", "a2");
            submit(client, "enunciado", diamond);

            // 3) Devem ser recusadas
            Graph unknownType = new Graph();
            unknownType.addStage("x", "X");
            submit(client, "tipo sem agentes", unknownType);

            Graph cycle = new Graph();
            cycle.addStage("a", "A");
            cycle.addStage("b", "B");
            cycle.addLink("a", "b");
            cycle.addLink("b", "a");
            submit(client, "ciclo", cycle);
        } finally {
            client.close();
            admin.close();
        }
    }

    private static void addAgent(ClientStub admin, String type, int port) {
        try {
            admin.addAgent(type, "127.0.0.1", port, 2);
        } catch (Exception e) {
            System.out.println(e.getMessage());
        }
    }

    private static void submit(ClientStub client, String name, Graph graph) {
        try {
            System.out.println(name + " -> " + client.submitTask(name, graph, List.of("sol")));
        } catch (Exception e) {
            System.out.println(name + " -> ERRO: " + e.getMessage());
        }
    }
}
