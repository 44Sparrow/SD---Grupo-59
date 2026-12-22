import java.util.ArrayDeque;
import java.util.Queue;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

// A fila de etapas de uma letra. Todas as ligações a agentes dessa letra tiram daqui trabalho.
public class StageQueue {

    private final String type;
    private final Queue<Stage> stages = new ArrayDeque<>();
    private int connections = 0;

    private final ReentrantLock lock = new ReentrantLock();
    private final Condition hasWork = lock.newCondition();

    public StageQueue(String type) {
        this.type = type;
    }

    // Põe uma etapa na fila e acorda uma ligação para a tratar.
    public void put(Stage stage) {
        lock.lock();
        try {
            if (connections == 0) {
                stage.fail("não há agentes " + type + " a funcionar");
                return;
            }
            stages.add(stage);
            hasWork.signal();
        } finally {
            lock.unlock();
        }
    }

    // Tira a etapa mais antiga. Se a fila estiver vazia, dorme até chegar uma.
    public Stage take() throws InterruptedException {
        lock.lock();
        try {
            while (stages.isEmpty()) {
                hasWork.await();
            }
            return stages.remove();
        } finally {
            lock.unlock();
        }
    }

    public void connectionOpened() {
        lock.lock();
        try {
            connections++;
        } finally {
            lock.unlock();
        }
    }

    // Se era a última ligação, ninguém vai tratar o que está na fila: dá erro a tudo.
    public void connectionLost() {
        lock.lock();
        try {
            connections--;
            if (connections == 0) {
                while (!stages.isEmpty()) {
                    stages.remove().fail("não há agentes " + type + " a funcionar");
                }
            }
        } finally {
            lock.unlock();
        }
    }
}
