enum AgentStatus { ACTIVE, REMOVING }

// Os dados de um agente registado. Os que mudam são protegidos pelo lock da StageTypeQueue do seu tipo.
public class AgentInfo {
    final String host;
    final int port;
    final int maxConcurrencyN;

    AgentStatus status = AgentStatus.ACTIVE;
    int runningWorkers;  // workers que ainda não terminaram
    int busyConnections; // workers que não estão à espera de uma etapa

    // Quem pediu a remoção (null se ninguém pediu).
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
