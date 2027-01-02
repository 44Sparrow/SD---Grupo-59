import java.io.IOException;
import java.util.List;
import java.util.Scanner;

// menu no terminal, a parte da rede está toda no ClientStub
// a thread principal trata dos menus, submeter tarefas e remover agentes
// correm em threads à parte porque podem demorar
public class Client implements NotificationListener {
    private final ClientStub stub = new ClientStub();
    private final Scanner in = new Scanner(System.in); // só a thread principal é que usa
    private boolean connected = false;
    private String user; // null antes do login

    // menu inicial e depois o menu de quem entrou
    public static void main(String[] args) {
        Client client = new Client();
        try {
            client.startMenu();
            if (client.user.equals("admin")) { // o nome do admin é sempre este
                client.adminMenu();
            } else {
                client.clientMenu();
            }
        } catch (Exception e) {
            // acontece com o Ctrl+D, saímos sem mostrar erro
            client.stub.close();
        }
    }

    // repete até fazer login, se der erro mostra a mensagem e volta ao menu
    private void startMenu() {
        while (user == null) {
            System.out.println("""

                    1 - Connect
                    2 - Registar
                    3 - Login""");
            try {
                switch (ask("Opção")) {
                    case "1" -> connect();
                    case "2" -> register();
                    case "3" -> login();
                    default -> System.out.println("Opção inválida.");
                }
            } catch (IOException e) {
                System.out.println("Erro: " + e.getMessage());
            }
        }
    }

    // menu do cliente
    private void clientMenu() {
        while (true) {
            System.out.println("""

                    1 - Submeter tarefa
                    2 - Consultar estado""");
            try {
                switch (ask("Opção")) {
                    case "1" -> submitTask();
                    case "2" -> show(stub.queryState());
                    default -> System.out.println("Opção inválida.");
                }
            } catch (IOException e) {
                System.out.println("Erro: " + e.getMessage());
            }
        }
    }

    // menu do admin
    private void adminMenu() {
        while (true) {
            System.out.println("""

                    1 - Adicionar agente
                    2 - Remover agente
                    3 - Nova janela para cliente
                    4 - Nova janela para instituição
                    5 - Consultar estado
                    6 - Fechar programa""");
            try {
                switch (ask("Opção")) {
                    case "1" -> addAgent();
                    case "2" -> removeAgent();
                    case "3" -> {
                        stub.startNewClientWindow(ask("Cliente"));
                        System.out.println("Nova janela iniciada.");
                    }
                    case "4" -> {
                        stub.startNewInstitutionWindow(ask("Instituição"));
                        System.out.println("Nova janela iniciada.");
                    }
                    case "5" -> show(stub.queryAdminState());
                    case "6" -> {
                        // só fecha o admin, o servidor continua
                        stub.close();
                        return;
                    }
                    default -> System.out.println("Opção inválida.");
                }
            } catch (IOException e) {
                System.out.println("Erro: " + e.getMessage());
            }
        }
    }

    // liga ao servidor, só há uma ligação por cliente
    private void connect() throws IOException {
        if (connected) {
            throw new IOException("já existe uma ligação.");
        }
        String host = ask("Endereço");
        int port = askPort();
        stub.connect(host, port, this); // this porque é esta classe que recebe os avisos
        connected = true;
        System.out.println("Ligado.");
    }

    // cria a conta
    private void register() throws IOException {
        checkConnected();
        stub.register(ask("Nome"), ask("Palavra-passe"), ask("Instituição"));
        System.out.println("Registado. Falta fazer login.");
    }

    // se o login falhar o user continua a null
    private void login() throws IOException {
        checkConnected();
        String name = ask("Nome");
        stub.login(name, ask("Palavra-passe"));
        user = name;
    }

    // não dá para fazer pedidos sem connect
    private void checkConnected() throws IOException {
        if (!connected) {
            throw new IOException("primeiro é preciso fazer connect.");
        }
    }

    // lê a tarefa e manda numa thread à parte
    // assim o menu não fica preso e dá para ter várias tarefas ao mesmo tempo
    private void submitTask() throws IOException {
        String name = ask("Nome da tarefa");
        Graph graph = askGraph();
        List<String> input = askWords("Input (ex: ola mundo)");
        Thread t = new Thread(() -> runTask(name, graph, input), "task_" + name);
        t.start();
    }

    private void runTask(String name, Graph graph, List<String> input) {
        try {
            System.out.println("\n[" + name + "] resultado: " + stub.submitTask(name, graph, input));
        } catch (IOException e) {
            System.out.println("\n[" + name + "] erro: " + e.getMessage());
        }
    }

    // faz o grafo com as etapas e as ligações
    // os ciclos e os tipos sem agentes é o servidor que verifica
    private Graph askGraph() throws IOException {
        Graph graph = new Graph();
        for (String stage : askWords("Etapas (ex: a1:A b:B c:C a2:A)")) {
            String[] parts = split(stage, ":");
            graph.addNode(parts[0], parts[1]);
        }
        for (String link : askWords("Ligações (ex: a1-b a1-c b-a2 c-a2)")) {
            String[] parts = split(link, "-");
            graph.addEdge(parts[0], parts[1]);
        }
        return graph;
    }

    // o agente já tem de estar a correr
    private void addAgent() throws IOException {
        String type = ask("Tipo");
        String host = ask("Endereço");
        int port = askPort();
        stub.addAgent(type, host, port, askNumber("Máximo de etapas"));
        System.out.println("Agente adicionado.");
    }

    // numa thread à parte, porque o servidor só responde quando o agente acabar o que está a fazer
    private void removeAgent() throws IOException {
        String type = ask("Tipo");
        String host = ask("Endereço");
        int port = askPort();
        Thread t = new Thread(() -> runRemoval(type, host, port), "remocao_" + type + "_" + host + "_" + port);
        t.start();
    }

    private void runRemoval(String type, String host, int port) {
        try {
            stub.removeAgent(type, host, port);
            System.out.println("\nAgente " + type + " em " + host + ":" + port + " removido.");
        } catch (IOException e) {
            System.out.println("\nErro: " + e.getMessage());
        }
    }

    // mostra as linhas do estado
    private void show(List<String> lines) {
        for (String line : lines) {
            System.out.println(line);
        }
    }

    // faz a pergunta e lê a resposta
    private String ask(String question) {
        System.out.print(question + ": ");
        return in.nextLine().trim();
    }

    // separa por espaços, linha vazia dá lista vazia
    private List<String> askWords(String question) {
        String line = ask(question);
        return line.isEmpty() ? List.of() : List.of(line.split(" +"));
    }

    // IOException para o menu tratar como os outros erros
    private int askNumber(String question) throws IOException {
        try {
            return Integer.parseInt(ask(question));
        } catch (NumberFormatException e) {
            throw new IOException("isso não é um número.");
        }
    }

    // verificamos aqui porque o Socket não dá IOException com portos inválidos
    private int askPort() throws IOException {
        int port = askNumber("Porto");
        if (port < 1 || port > 65535) {
            throw new IOException("o porto tem de estar entre 1 e 65535.");
        }
        return port;
    }

    // "a1:A" fica "a1" e "A"
    private String[] split(String text, String separator) throws IOException {
        String[] parts = text.split(separator);
        if (parts.length != 2) {
            throw new IOException("\"" + text + "\" não está no formato certo.");
        }
        return parts;
    }

    // avisos, chamados pela thread de leitura do ClientStub
    // começam com \n porque podem aparecer a meio do menu

    // ficou sem tokens
    @Override
    public void onTaskBlocked(String taskName) {
        System.out.println("\n[" + taskName + "] bloqueada por falta de tokens.");
    }

    // já há tokens, a tarefa continua
    @Override
    public void onTaskResumed(String taskName) {
        System.out.println("\n[" + taskName + "] retomada.");
    }

    // exit porque a thread principal está presa à espera do teclado
    @Override
    public void onConnectionLost() {
        System.out.println("\nA ligação ao servidor caiu.");
        System.exit(1);
    }
}
