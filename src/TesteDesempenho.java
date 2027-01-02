import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.Socket;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.locks.ReentrantLock;

// testes de desempenho, antes é preciso ligar o servidor e os agentes:
//   java CoordinatorServer 12345 64 admin 30000 32 1 1000000000 1000000000
//   java -jar agent.jar A 15001 16
//   java -jar agent.jar B 15002 16
//   java -jar agent.jar C 15003 16
//
// e depois: java TesteDesempenho [cargas | clientes | agentes | lentos]
// sem argumentos corre todos
public class TesteDesempenho {
    private static final String HOST = "127.0.0.1";
    private static final int PORT = 12345;
    private static final int THREADS_PER_CLIENT = 4;
    private static final int CONNECTIONS = 8; // ligações a cada agente
    private static final long WARMUP_MS = 1000; // este tempo não conta
    private static final long MEASURE_MS = 3000;

    private static int nextUser = 1;

    // o que cada thread vai repetir
    private enum Operation { QUERY, ONE_STAGE, CHAIN, DIAMOND }

    public static void main(String[] args) throws Exception {
        String test = args.length > 0 ? args[0] : "todos";
        ClientStub admin = new ClientStub();
        admin.connect(HOST, PORT, null);
        try {
            admin.login("admin", "admin");
            setConnections(admin, CONNECTIONS);
            measure(8, Operation.DIAMOND); // aquecimento, o java ao início é mais lento

            if (test.equals("cargas") || test.equals("todos")) {
                testWorkloads();
            }
            if (test.equals("clientes") || test.equals("todos")) {
                testClients();
            }
            if (test.equals("agentes") || test.equals("todos")) {
                testAgents(admin);
            }
            if (test.equals("lentos") || test.equals("todos")) {
                testSlowClients();
            }
        } finally {
            admin.close();
        }
    }

    // 1) vários tipos de pedidos com 8 clientes
    private static void testWorkloads() throws Exception {
        System.out.println("\n== Cargas de trabalho (8 clientes) ==");
        print("só consultas de estado", measure(8, Operation.QUERY));
        print("tarefas de 1 etapa", measure(8, Operation.ONE_STAGE));
        print("tarefas de 4 etapas em cadeia", measure(8, Operation.CHAIN));
        print("tarefas de 4 etapas do enunciado", measure(8, Operation.DIAMOND));
        print("metade consultas, metade tarefas", measure(8, Operation.QUERY, Operation.DIAMOND));
    }

    // 2) cada vez mais clientes
    private static void testClients() throws Exception {
        System.out.println("\n== Escalabilidade: número de clientes (tarefas do enunciado) ==");
        for (int clients = 1; clients <= 128; clients *= 2) {
            print(clients + " clientes", measure(clients, Operation.DIAMOND));
        }
    }

    // 3) cada vez mais ligações por agente
    private static void testAgents(ClientStub admin) throws Exception {
        System.out.println("\n== Escalabilidade: ligações por agente (32 clientes) ==");
        for (int n = 1; n <= 16; n *= 2) {
            setConnections(admin, n);
            print("N = " + n, measure(32, Operation.DIAMOND));
        }
        setConnections(admin, CONNECTIONS);
    }

    // 4) clientes normais ao mesmo tempo que outros não leem as respostas
    private static void testSlowClients() throws Exception {
        System.out.println("\n== Robustez: clientes que não leem as respostas (8 clientes normais) ==");
        int[] counts = {0, 1, 8, 32};
        for (int count : counts) {
            List<SlowClient> slowClients = new ArrayList<>();
            for (int i = 0; i < count; i++) {
                SlowClient slow = new SlowClient(newUser());
                slowClients.add(slow);
                slow.start();
            }
            long sent = waitUntilStuck(slowClients);
            print(count + " lentos", measure(8, Operation.DIAMOND));
            if (count > 0) {
                System.out.println("      cada lento enviou, em média, " + sent / count
                        + " pedidos até o servidor deixar de ler");
            }
            for (SlowClient slow : slowClients) {
                slow.close();
            }
        }
    }

    // espera até os lentos ficarem presos e devolve quantos pedidos mandaram
    private static long waitUntilStuck(List<SlowClient> slowClients) throws InterruptedException {
        long before = -1;
        long now = 0;
        while (now != before) {
            before = now;
            Thread.sleep(1000);
            now = 0;
            for (SlowClient slow : slowClients) {
                now += slow.getSent();
            }
        }
        return now;
    }

    // regista os 3 agentes outra vez com n ligações
    private static void setConnections(ClientStub admin, int n) throws IOException {
        String[] types = {"A", "B", "C"};
        for (int i = 0; i < types.length; i++) {
            try {
                admin.removeAgent(types[i], HOST, 15001 + i);
            } catch (IOException e) {
                // ainda não estava registado
            }
            admin.addAgent(types[i], HOST, 15001 + i, n);
        }
    }

    // liga os clientes, corre as threads todas e junta os tempos
    // se houver mais do que uma operação as threads dividem-se
    private static Result measure(int clients, Operation... operations) throws Exception {
        List<ClientStub> stubs = new ArrayList<>();
        for (int i = 0; i < clients; i++) {
            ClientStub stub = new ClientStub();
            stub.connect(HOST, PORT, null);
            String user = newUser();
            stub.register(user, "1234", "uminho");
            stub.login(user, "1234");
            stubs.add(stub);
        }

        long start = System.currentTimeMillis() + WARMUP_MS;
        List<Worker> workers = new ArrayList<>();
        List<Thread> threads = new ArrayList<>();
        for (ClientStub stub : stubs) {
            for (int i = 0; i < THREADS_PER_CLIENT; i++) {
                Worker worker = new Worker(stub, operations[i % operations.length], start);
                Thread thread = new Thread(worker);
                workers.add(worker);
                threads.add(thread);
                thread.start();
            }
        }
        for (Thread thread : threads) {
            thread.join();
        }
        for (ClientStub stub : stubs) {
            stub.close();
        }

        Result result = new Result();
        for (Worker worker : workers) {
            result.times.addAll(worker.times);
            result.errors += worker.errors;
        }
        Collections.sort(result.times);
        return result;
    }

    private static String newUser() {
        // com o tempo no nome dá para correr o teste várias vezes
        return "u" + System.currentTimeMillis() + "-" + nextUser++;
    }

    private static void print(String name, Result r) {
        if (r.times.isEmpty()) {
            System.out.println(name + ": nenhuma resposta, " + r.errors + " erros");
            return;
        }
        long sum = 0;
        for (long time : r.times) {
            sum += time;
        }
        double perSecond = r.times.size() * 1000.0 / MEASURE_MS;
        double average = sum / 1e6 / r.times.size();
        double p99 = r.times.get(r.times.size() * 99 / 100) / 1e6;
        System.out.println(String.format("%-34s %8.0f pedidos/s   média %7.2f ms   p99 %7.2f ms   %d erros",
                name, perSecond, average, p99, r.errors));
    }

    private static Graph createGraph(Operation operation) throws IOException {
        Graph graph = new Graph();
        graph.addNode("a1", "A");
        if (operation == Operation.ONE_STAGE) {
            return graph;
        }
        graph.addNode("b", "B");
        graph.addNode("c", "C");
        graph.addNode("a2", "A");
        graph.addEdge("a1", "b");
        graph.addEdge("c", "a2");
        if (operation == Operation.CHAIN) { // a1 -> b -> c -> a2
            graph.addEdge("b", "c");
        } else { // a1 -> (b e c) -> a2
            graph.addEdge("a1", "c");
            graph.addEdge("b", "a2");
        }
        return graph;
    }

    private static class Result {
        final List<Long> times = new ArrayList<>(); // nanossegundos
        long errors = 0;
    }

    // uma thread de um cliente, guarda os seus tempos e lemos depois do join
    private static class Worker implements Runnable {
        private final ClientStub stub;
        private final Operation operation;
        private final long start;
        final List<Long> times = new ArrayList<>();
        long errors = 0;

        Worker(ClientStub stub, Operation operation, long start) {
            this.stub = stub;
            this.operation = operation;
            this.start = start;
        }

        @Override
        public void run() {
            while (System.currentTimeMillis() < start + MEASURE_MS) {
                try {
                    long before = System.nanoTime();
                    if (operation == Operation.QUERY) {
                        stub.queryState();
                    } else {
                        stub.submitTask("t", createGraph(operation), List.of("sol"));
                    }
                    long time = System.nanoTime() - before;
                    long now = System.currentTimeMillis();
                    if (now >= start && now < start + MEASURE_MS) {
                        times.add(time);
                    }
                } catch (IOException e) {
                    errors++;
                    return;
                }
            }
        }
    }

    // cliente que manda pedidos e nunca lê as respostas
    // não dá para usar o ClientStub porque ele está sempre a ler
    private static class SlowClient {
        private final Socket socket;
        private final DataOutputStream out;
        private final ReentrantLock lock = new ReentrantLock();
        private long sent = 0;

        SlowClient(String user) throws IOException {
            socket = new Socket(HOST, PORT);
            out = new DataOutputStream(socket.getOutputStream());
            DataInputStream in = new DataInputStream(socket.getInputStream());
            byte[] auth = Message.encodeAuth(user, "1234", "uminho");
            new Message(1, MessageType.REGISTER, auth).writeTo(out);
            Message.readFrom(in);
            new Message(2, MessageType.LOGIN, auth).writeTo(out);
            Message.readFrom(in);
        }

        void start() {
            new Thread(() -> sendLoop()).start();
        }

        private void sendLoop() {
            try {
                byte[] task = Message.encodeTask(createGraph(Operation.DIAMOND), List.of("sol"));
                int reqId = 3;
                while (true) {
                    new Message(reqId++, MessageType.SUBMIT_TASK, task).writeTo(out);
                    new Message(reqId++, MessageType.QUERY_CLIENT_STATE, new byte[0]).writeTo(out);
                    lock.lock();
                    try {
                        sent += 2;
                    } finally {
                        lock.unlock();
                    }
                }
            } catch (IOException e) {
                // fechámos a ligação no fim do teste
            }
        }

        long getSent() {
            lock.lock();
            try {
                return sent;
            } finally {
                lock.unlock();
            }
        }

        void close() throws IOException {
            socket.close();
        }
    }
}
