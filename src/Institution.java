import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.locks.ReentrantLock;

// Uma instituição: os seus tokens, os dos seus clientes e as etapas bloqueadas por falta deles.
// Um só lock protege tudo, para se reservar no cliente e na instituição ao mesmo tempo.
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

    // Reserva T tokens no cliente e na instituição, nos dois ou em nenhum.
    // Sem saldo, a etapa fica na lista das bloqueadas e devolve false.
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

    // A etapa vai ser enviada ao agente: a reserva passa a consumo.
    // Uma etapa repetida, porque o agente falhou, não paga outra vez.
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

    // A etapa foi cancelada antes de ser enviada: devolve os tokens que tinha reservados.
    // Devolve as etapas bloqueadas que aproveitaram esse saldo, já com a reserva feita.
    public List<Stage> releaseReservation(Stage stage) {
        User user = stage.getTask().getUser();
        lock.lock();
        try {
            if (stage.tokensCommitted) {
                return List.of(); // Já foi enviada uma vez, por isso conta como consumo.
            }
            user.reserved -= costT;
            reserved -= costT;
            return retryBlocked();
        } finally {
            lock.unlock();
        }
    }

    // Para cancelar uma tarefa. Devolve false se a etapa não estava bloqueada.
    public boolean removeBlocked(Stage stage) {
        lock.lock();
        try {
            return blockedStages.remove(stage);
        } finally {
            lock.unlock();
        }
    }

    // Nova janela da instituição. Não mexe no consumo dos clientes.
    // Devolve as etapas que deixaram de estar bloqueadas, já com a reserva feita.
    public List<Stage> resetInstitutionWindow() {
        lock.lock();
        try {
            consumed = 0;
            return retryBlocked();
        } finally {
            lock.unlock();
        }
    }

    // Nova janela de um cliente. Não mexe no consumo da instituição.
    public List<Stage> resetClientWindow(User user) {
        lock.lock();
        try {
            user.consumed = 0;
            return retryBlocked();
        } finally {
            lock.unlock();
        }
    }

    // Os tokens usados pelo cliente e pela instituição, em texto. O uso soma o consumo e as reservas.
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

    // Para o administrador, que vê o consumo e as reservas em separado.
    public String describeTokens() {
        lock.lock();
        try {
            return "Instituição " + name + ": " + consumed + " gastos, " + reserved + " reservados, limite " + limitLI;
        } finally {
            lock.unlock();
        }
    }

    // O mesmo para um dos seus clientes.
    public String describeTokens(User user) {
        lock.lock();
        try {
            return "Cliente " + user.getUsername() + " (" + name + "): " + user.consumed + " gastos, "
                    + user.reserved + " reservados, limite " + user.limitLC;
        } finally {
            lock.unlock();
        }
    }

    // Soma a cada tipo de etapa as que estão aqui bloqueadas.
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

    // Os métodos seguintes chamam-se com o lock.

    private boolean reserve(Stage stage) {
        User user = stage.getTask().getUser();
        if (user.consumed + user.reserved + costT > user.limitLC || consumed + reserved + costT > limitLI) {
            return false;
        }
        user.reserved += costT;
        reserved += costT;
        return true;
    }

    // Volta a tentar as bloqueadas por ordem de chegada e tira da lista as que já têm saldo.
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
