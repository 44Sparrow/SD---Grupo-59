// um utilizador, o consumed e o reserved usam o lock da instituição
public class User {
    private final String username;
    private final String password;
    private final Institution institution; // null no admin
    final int limitLC;

    int consumed = 0; // tokens já gastos nesta janela
    int reserved = 0; // tokens das etapas na fila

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
