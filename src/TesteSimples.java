import java.util.List;

public class TesteSimples {
    public static void main(String[] args) throws Exception {
        String host = args.length > 0 ? args[0] : "127.0.0.1";
        int port = args.length > 1 ? Integer.parseInt(args[1]) : 12345;

        ClientStub stub = new ClientStub();
        stub.connect(host, port, new NotificationListener() {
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
        ClientStub admin = new ClientStub();
        admin.connect(host, port, null);

        try {
            // 1) Deve falhar por não estar autenticado
            try {
                stub.queryState();
                System.out.println("ERRO: queryState devia ter falhado sem login");
            } catch (Exception e) {
                System.out.println("OK (bloqueado sem login): " + e.getMessage());
            }

            // 2) Registo e login
            stub.register("ana", "1234", "uminho");
            stub.login("ana", "1234");
            System.out.println("OK: registo e login");

            // 3) Os pedidos de administrador são recusados aos clientes
            try {
                stub.queryAdminState();
                System.out.println("ERRO: queryAdminState devia ter falhado para um cliente");
            } catch (Exception e) {
                System.out.println("OK (bloqueado a clientes): " + e.getMessage());
            }
            admin.login("admin", "admin");
            System.out.println("OK: login de administrador");

            // 4) Adicionar um agente, lançado antes com: java -jar agent.jar A 15001 2
            try {
                admin.addAgent("A", "127.0.0.1", 15001, 2);
                System.out.println("OK: agente adicionado");
            } catch (Exception e) {
                System.out.println(e.getMessage());
            }

            // 5) Várias threads concorrentes na mesma ligação
            Thread[] threads = new Thread[6];
            for (int i = 0; i < threads.length; i++) {
                final int id = i;
                threads[i] = new Thread(() -> {
                    try {
                        List<String> state = (id % 2 == 0) ? admin.queryState() : admin.queryAdminState();
                        System.out.println("Thread " + id + " -> " + state);
                    } catch (Exception e) {
                        System.err.println("Thread " + id + " falhou: " + e.getMessage());
                    }
                }, "req-" + i);
                threads[i].start();
            }
            for (Thread t : threads) {
                t.join();
            }
        } finally {
            stub.close();
            admin.close();
        }
    }
}
