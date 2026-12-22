import java.io.IOException;
import java.util.List;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

// Uma etapa: as palavras a tratar e o sítio onde fica o resultado.
public class Stage {

    private final List<String> words;
    private List<String> result;
    private String error;

    private final ReentrantLock lock = new ReentrantLock();
    private final Condition finished = lock.newCondition();

    public Stage(List<String> words) {
        this.words = words;
    }

    public List<String> getWords() {
        return words;
    }

    // Quem pediu a etapa dorme aqui até haver resultado ou erro.
    public List<String> waitForResult() throws IOException, InterruptedException {
        lock.lock();
        try {
            while (result == null && error == null) {
                finished.await();
            }
            if (error != null) {
                throw new IOException(error);
            }
            return result;
        } finally {
            lock.unlock();
        }
    }

    // Correu bem: guarda o resultado e acorda quem está à espera.
    public void complete(List<String> result) {
        lock.lock();
        try {
            this.result = result;
            finished.signal();
        } finally {
            lock.unlock();
        }
    }

    // Correu mal: guarda o erro e acorda quem está à espera.
    public void fail(String error) {
        lock.lock();
        try {
            this.error = error;
            finished.signal();
        } finally {
            lock.unlock();
        }
    }
}
