enum AgentStatus { ACTIVE, REMOVING }

// dados de um agente, o que muda aqui usa o lock da StageTypeQueue
public class AgentInfo {
    final String host;
    final int port;
    final int maxConcurrencyN;

    AgentStatus status = AgentStatus.ACTIVE;
    int runningWorkers;  // workers que ainda estão a correr
    int busyConnections; // workers ocupados com uma etapa

    // quem pediu para remover (null se ninguém pediu)
    ClientSession removeRequester;
    int removeRequestId;

    public AgentInfo(String host, int port, int maxConcurrencyN) {
        this.host = host;
        this.port = port;
        this.maxConcurrencyN = maxConcurrencyN;
        this.runningWorkers = maxConcurrencyN;
        this.busyConnections = maxConcurrencyN;
    }
}
