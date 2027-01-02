import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.locks.ReentrantLock;

// guarda os tokens da instituição e dos clientes, e as etapas bloqueadas
// é um lock para tudo porque temos de ver os dois limites ao mesmo tempo
public class Institution {
    private final String name;
    private final int limitLI;
    private final int costT;

    private final ReentrantLock lock = new ReentrantLock();
    private int consumed = 0;
    private int reserved = 0;
    private final List<Stage> blockedStages = new LinkedList<>(); // por ordem de chegada

    public Institution(String name, int limitLI, int costT) {
        this.name = name;
        this.limitLI = limitLI;
        this.costT = costT;
    }

    public String getName() {
        return name;
    }

    // reserva T tokens no cliente e na instituição
    // se faltar num dos dois não reserva nada e a etapa fica bloqueada
    public boolean tryReserve(Stage stage) {
        lock.lock();
        try {
            if (reserve(stage)) {
                return true;
            }
            blockedStages.add(stage);
            return false;
        } finally {
            lock.unlock();
        }
    }

    // a etapa vai para o agente, os tokens reservados passam a gastos
    // se for repetida porque o agente falhou não paga outra vez
    public void commitConsumption(Stage stage) {
        User user = stage.getTask().getUser();
        lock.lock();
        try {
            if (stage.tokensCommitted) {
                return;
            }
            stage.tokensCommitted = true;
            user.reserved -= costT;
            reserved -= costT;
            user.consumed += costT;
            consumed += costT;
        } finally {
            lock.unlock();
        }
    }

    // a etapa não chegou a ser enviada, devolve os tokens
    // devolve as bloqueadas que conseguiram ficar com eles
    public List<Stage> releaseReservation(Stage stage) {
        User user = stage.getTask().getUser();
        lock.lock();
        try {
            if (stage.tokensCommitted) {
                return List.of(); // já foi enviada, os tokens ficam gastos
            }
            user.reserved -= costT;
            reserved -= costT;
            return retryBlocked();
        } finally {
            lock.unlock();
        }
    }

    // usado quando se cancela uma tarefa, false se não estava bloqueada
    public boolean removeBlocked(Stage stage) {
        lock.lock();
        try {
            return blockedStages.remove(stage);
        } finally {
            lock.unlock();
        }
    }

    // nova janela da instituição, os clientes ficam iguais
    // devolve as etapas que já podem avançar
    public List<Stage> resetInstitutionWindow() {
        lock.lock();
        try {
            consumed = 0;
            return retryBlocked();
        } finally {
            lock.unlock();
        }
    }

    // nova janela de um cliente, a instituição fica igual
    public List<Stage> resetClientWindow(User user) {
        lock.lock();
        try {
            user.consumed = 0;
            return retryBlocked();
        } finally {
            lock.unlock();
        }
    }

    // tokens usados, a contar com os reservados
    public List<String> getUsage(User user) {
        lock.lock();
        try {
            return List.of(
                    "Tokens do cliente: " + (user.consumed + user.reserved) + " de " + user.limitLC,
                    "Tokens da instituição " + name + ": " + (consumed + reserved) + " de " + limitLI);
        } finally {
            lock.unlock();
        }
    }

    // para o admin, com gastos e reservados separados
    public String describeTokens() {
        lock.lock();
        try {
            return "Instituição " + name + ": " + consumed + " gastos, " + reserved + " reservados, limite " + limitLI;
        } finally {
            lock.unlock();
        }
    }

    // igual mas para um cliente
    public String describeTokens(User user) {
        lock.lock();
        try {
            return "Cliente " + user.getUsername() + " (" + name + "): " + user.consumed + " gastos, "
                    + user.reserved + " reservados, limite " + user.limitLC;
        } finally {
            lock.unlock();
        }
    }

    // conta as bloqueadas de cada tipo
    public void countBlocked(Map<String, Integer> countByType) {
        lock.lock();
        try {
            for (Stage stage : blockedStages) {
                String type = stage.getStageType();
                countByType.put(type, countByType.getOrDefault(type, 0) + 1);
            }
        } finally {
            lock.unlock();
        }
    }

    // daqui para baixo é preciso já ter o lock

    private boolean reserve(Stage stage) {
        User user = stage.getTask().getUser();
        if (user.consumed + user.reserved + costT > user.limitLC || consumed + reserved + costT > limitLI) {
            return false;
        }
        user.reserved += costT;
        reserved += costT;
        return true;
    }

    // tenta outra vez as bloqueadas, por ordem de chegada
    private List<Stage> retryBlocked() {
        List<Stage> resumed = new ArrayList<>();
        Iterator<Stage> it = blockedStages.iterator();
        while (it.hasNext()) {
            Stage stage = it.next();
            if (reserve(stage)) {
                it.remove();
                resumed.add(stage);
            }
        }
        return resumed;
    }
}
