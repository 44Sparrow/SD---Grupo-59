import java.io.IOException;
import java.util.List;
import java.util.Scanner;

// Interface do utilizador, pelo terminal. Só lê o que se escreve e mostra os resultados: a comunicação
// com o servidor é toda feita pelo ClientStub, que é a biblioteca do cliente.
//
// Threads:
//   - a principal mostra os menus e lê o teclado;
//   - uma por cada pedido que pode demorar (submeter uma tarefa ou remover um agente);
//   - a de leitura do ClientStub, que chama os métodos do NotificationListener, no fim deste ficheiro.
public class Client implements NotificationListener {
    private final ClientStub stub = new ClientStub();
    private final Scanner in = new Scanner(System.in); // só é usado pela thread principal
    private boolean connected = false;
    private String user; // nome de quem fez login (null até lá)

    // Começa pelo menu inicial. Depois do login, o menu depende de quem entrou.
    public static void main(String[] args) {
        Client client = new Client();
        try {
            client.startMenu();
            if (client.user.equals("admin")) { // o nome do administrador é fixo no servidor
                client.adminMenu();
            } else {
                client.clientMenu();
            }
        } catch (Exception e) {
            // O Scanner lança isto quando o input acaba (Ctrl+D): termina sem mostrar um erro.
            client.stub.close();
        }
    }

    // Menu inicial: repete até o login ser aceite.
    // Em todos os menus, um erro só mostra a mensagem e volta a mostrar as opções.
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

    // Menu de um cliente normal. Não tem opção para fechar, porque essa só existe no do administrador.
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

    // Menu do administrador.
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
                        // Fecha a ligação deste administrador. O servidor continua a correr.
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

    // Abre a ligação ao servidor. Só há uma por cliente, usada por todos os pedidos.
    private void connect() throws IOException {
        if (connected) {
            throw new IOException("já existe uma ligação.");
        }
        String host = ask("Endereço");
        int port = askPort();
        stub.connect(host, port, this); // "this" porque é este objeto que recebe as notificações
        connected = true;
        System.out.println("Ligado.");
    }

    // Cria a conta. Se a instituição não existir, o servidor também a cria.
    private void register() throws IOException {
        checkConnected();
        stub.register(ask("Nome"), ask("Palavra-passe"), ask("Instituição"));
        System.out.println("Registado. Falta fazer login.");
    }

    // Se o servidor recusar, o stub.login lança IOException e o user continua a null.
    private void login() throws IOException {
        checkConnected();
        String name = ask("Nome");
        stub.login(name, ask("Palavra-passe"));
        user = name;
    }

    // Antes do connect não há ligação por onde enviar pedidos.
    private void checkConnected() throws IOException {
        if (!connected) {
            throw new IOException("primeiro é preciso fazer connect.");
        }
    }

    // Lê uma tarefa e envia-a. O stub.submitTask só volta quando chega o resultado, por isso é chamado
    // numa thread própria: o menu continua disponível e podem correr várias tarefas ao mesmo tempo.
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

    // Constrói o grafo: cada etapa é um nó, com o tipo como etiqueta, e cada ligação é uma aresta.
    // Aqui só se deteta o que está mal escrito. Os ciclos e os tipos sem agentes são recusados pelo servidor.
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

    // Regista um agente que já esteja a correr. O servidor liga-se logo a ele e dá erro se não conseguir.
    private void addAgent() throws IOException {
        String type = ask("Tipo");
        String host = ask("Endereço");
        int port = askPort();
        stub.addAgent(type, host, port, askNumber("Máximo de etapas"));
        System.out.println("Agente adicionado.");
    }

    // O servidor só confirma a remoção quando acabarem as etapas que o agente está a executar.
    // Como pode demorar, também é pedida numa thread própria.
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

    // Mostra as linhas que o servidor devolve nas consultas de estado.
    private void show(List<String> lines) {
        for (String line : lines) {
            System.out.println(line);
        }
    }

    // Faz uma pergunta e devolve a resposta, sem espaços no início nem no fim.
    private String ask(String question) {
        System.out.print(question + ": ");
        return in.nextLine().trim();
    }

    // Lê uma linha e separa-a por espaços. Uma linha vazia dá uma lista vazia (ex: grafo sem ligações).
    private List<String> askWords(String question) {
        String line = ask(question);
        return line.isEmpty() ? List.of() : List.of(line.split(" +"));
    }

    // Lança IOException se não for um número, para o menu tratar este erro como os outros.
    private int askNumber(String question) throws IOException {
        try {
            return Integer.parseInt(ask(question));
        } catch (NumberFormatException e) {
            throw new IOException("isso não é um número.");
        }
    }

    // Verifica os limites aqui, porque o Socket não lança IOException com um porto impossível.
    private int askPort() throws IOException {
        int port = askNumber("Porto");
        if (port < 1 || port > 65535) {
            throw new IOException("o porto tem de estar entre 1 e 65535.");
        }
        return port;
    }

    // Separa, por exemplo, "a1:A" em "a1" e "A".
    private String[] split(String text, String separator) throws IOException {
        String[] parts = text.split(separator);
        if (parts.length != 2) {
            throw new IOException("\"" + text + "\" não está no formato certo.");
        }
        return parts;
    }

    // Métodos do NotificationListener. Quem os chama é a thread de leitura do ClientStub, quando chega
    // uma notificação. Como pode ser a meio de um menu, as mensagens começam por mudar de linha.

    // Uma etapa da tarefa ficou sem tokens e está à espera deles.
    @Override
    public void onTaskBlocked(String taskName) {
        System.out.println("\n[" + taskName + "] bloqueada por falta de tokens.");
    }

    // Já há tokens (ex: o administrador iniciou uma nova janela) e a tarefa continua.
    @Override
    public void onTaskResumed(String taskName) {
        System.out.println("\n[" + taskName + "] retomada.");
    }

    // Sem ligação não há mais nada a fazer. O System.exit é preciso porque a thread principal está
    // parada à espera do teclado.
    @Override
    public void onConnectionLost() {
        System.out.println("\nA ligação ao servidor caiu.");
        System.exit(1);
    }
}
