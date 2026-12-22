import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

// Enviar e ler listas de palavras: primeiro a quantidade, depois cada palavra.
public class Messages {

    public static void writeStrings(DataOutputStream out, List<String> strings) throws IOException {
        out.writeInt(strings.size());
        for (String s : strings) {
            out.writeUTF(s);
        }
    }

    public static List<String> readStrings(DataInputStream in) throws IOException {
        int count = in.readInt();
        List<String> result = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            result.add(in.readUTF());
        }
        return result;
    }
}
