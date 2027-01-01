import java.io.IOException;
import java.util.List;

// Antes, lançar o servidor e agentes (ex. em terminais separados):
//   java CoordinatorServer 12345 64 admin 5000 32 1 100 150
//   java -jar agent.jar A 15001 2 -i   (com -i, a etapa só acaba quando se carregar em Enter)
//   java -jar agent.jar B 15002 2
//   java -jar agent.jar C 15003 2
//   java -jar agent.jar A 15004 2
public class TesteRemocaoAgente {
    public static void main(String[] args) throws Exception {
        String host = args.length > 0 ? args[0] : "127.0.0.1";
        int port = args.length > 1 ? Integer.parseInt(args[1]) : 12345;
        int portA1 = args.length > 2 ? Integer.parseInt(args[2]) : 15001;
        int portA2 = args.length > 3 ? Integer.parseInt(args[3]) : 15004;
        int portB = args.length > 4 ? Integer.parseInt(args[4]) : 15002;
        int portC = args.length > 5 ? Integer.parseInt(args[5]) : 15003;

        ClientStub admin = new ClientStub();
        admin.connect(host, port, null);
        ClientStub client = new ClientStub();
        client.connect(host, port, new NotificationListener() {
            @Override
            public void onTaskBlocked(String taskName) {
                System.out.println("[BLOCKED] " + taskName);
            }

            @Override
            public void onTaskResumed(String taskName) {
                System.out.println("[RESUMED] " + taskName);
            }

            @Override
            public void onConnectionLost() {
                System.out.println("[LIGAÇÃO PERDIDA]");
            }
        });

        try {
            admin.login("admin", "admin");
            admin.addAgent("A", host, portA1, 2);
            admin.addAgent("B", host, portB, 2);
            admin.addAgent("C", host, portC, 2);

            try {
                client.register("rui", "1234", "uminho");
            } catch (Exception ignored) {
            }
            client.login("rui", "1234");

            // 1) Remoção normal (agente extra A em portA2)
            admin.addAgent("A", host, portA2, 2);
            admin.removeAgent("A", host, portA2);
            System.out.println("OK 1 - remoção normal de A:" + portA2);

            // 2) Remoção com RPC em curso (uma só etapa A: termina o RPC e só depois confirma a remoção)
            Graph onlyA = new Graph();
            onlyA.addNode("a", "A");

            Thread task = new Thread(() -> {
                try {
                    System.out.println("OK 2 - tarefa terminou: " + client.submitTask("uma etapa", onlyA, List.of("sol")));
                } catch (IOException e) {
                    System.out.println("ERRO 2 - tarefa falhou: " + e.getMessage());
                }
            }, "tarefa");
            task.start();
            Thread.sleep(50); // dá tempo de a etapa chegar ao agente

            admin.removeAgent("A", host, portA1); // só volta quando a remoção estiver confirmada
            System.out.println("OK 2 - remoção de A:" + portA1 + " confirmada");
            task.join();

            // 3) Sem agentes do tipo A, novas tarefas que dependam de A devem falhar
            try {
                List<String> res = client.submitTask("sem-A", onlyA, List.of("sol"));
                System.out.println("AVISO - tarefa concluiu sem agentes A: " + res);
            } catch (Exception e) {
                System.out.println("OK 3 - tarefa falhou sem agentes A: " + e.getMessage());
            }

            System.out.println("Estado admin final: " + admin.queryAdminState());
        } finally {
            client.close();
            admin.close();
        }
    }
}

