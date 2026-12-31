// Um utilizador registado. O consumed e o reserved só se leem e mudam com o lock da sua instituição.
public class User {
    private final String username;
    private final String password;
    private final Institution institution; // null no administrador, que não gasta tokens
    final int limitLC;

    int consumed = 0; // tokens das etapas já enviadas a um agente, nesta janela
    int reserved = 0; // tokens das etapas que ainda estão na fila

    public User(String username, String password, Institution institution, int limitLC) {
        this.username = username;
        this.password = password;
        this.institution = institution;
        this.limitLC = limitLC;
    }

    public String getUsername() {
        return username;
    }

    public String getPassword() {
        return password;
    }

    public Institution getInstitution() {
        return institution;
    }
}
