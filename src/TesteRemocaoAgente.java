import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

// Antes, lançar o servidor e agentes (ex. em terminais separados):
//   java CoordinatorServer 12345 64 admin 5000 32 1 100 150
//   java MockAgent A 15001 200
//   java MockAgent B 15002 50
//   java MockAgent C 15003 50
//   java MockAgent A 15004 50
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

        ExecutorService pool = Executors.newFixedThreadPool(2);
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
            onlyA.addStage("a", "A");

            Future<List<String>> taskFuture = pool.submit((Callable<List<String>>) () ->
                    client.submitTask("uma-etapa-remocao", onlyA, List.of("sol")));
            Thread.sleep(50); // dá tempo de arrancar a execução no agente A:15001

            Future<Void> removeFuture = pool.submit(() -> {
                admin.removeAgent("A", host, portA1);
                return null;
            });

            List<String> out = taskFuture.get(30, TimeUnit.SECONDS);
            removeFuture.get(30, TimeUnit.SECONDS);
            System.out.println("OK 2 - tarefa terminou (" + out + ") e remoção de A:" + portA1 + " confirmada");

            // 3) Sem agentes do tipo A, novas tarefas que dependam de A devem falhar
            try {
                List<String> res = client.submitTask("sem-A", onlyA, List.of("sol"));
                System.out.println("AVISO - tarefa concluiu sem agentes A: " + res);
            } catch (Exception e) {
                System.out.println("OK 3 - tarefa falhou sem agentes A: " + e.getMessage());
            }

            System.out.println("Estado admin final: " + admin.queryAdminState());
        } finally {
            pool.shutdownNow();
            client.close();
            admin.close();
        }
    }
}

