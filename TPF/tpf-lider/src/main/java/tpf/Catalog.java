package tpf;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

// Catálogo do líder: onde estão as cópias de cada chunk. Fica só no líder (as réplicas nunca o recebem).
// Cada alteração reescreve catalogo.txt de forma atómica (temporário + fsync + ATOMIC_MOVE): um líder que
// morra a meio deixa sempre a versão anterior ou a nova, nunca metade.
//
// Sincronização: todos os métodos são synchronized no próprio catálogo. É usado pelo Replicador (thread de
// replicação, callbacks de ACK e temporizadores de ACK_TIMEOUT_MS) e pelo /estado (thread da JDA).
final class Catalog {
    private final Path ficheiro;
    private final int r;
    private final Map<String, EntradaCatalogo> entradas = new LinkedHashMap<>();

    private Catalog(Path ficheiro, int r) {
        this.ficheiro = ficheiro;
        this.r = r;
    }

    // carregado no arranque do líder
    static Catalog carregar(Path ficheiro, int r) throws IOException {
        Catalog c = new Catalog(ficheiro, r);
        if (Files.exists(ficheiro)) {
            int n = 0;
            for (String l : Files.readAllLines(ficheiro, StandardCharsets.UTF_8)) {
                n++;
                if (l.isBlank()) continue;
                try {
                    EntradaCatalogo e = EntradaCatalogo.deLinha(l.trim());
                    c.entradas.put(e.chunkId, e);
                } catch (IllegalArgumentException e) {
                    throw new IOException(ficheiro + ", linha " + n + ": " + e.getMessage());
                }
            }
        }
        return c;
    }

    // um chunk acabado de selar entra como SELADO e sem cópias; devolve false se já lá estava
    synchronized boolean adicionar(EntradaCatalogo e) {
        if (entradas.containsKey(e.chunkId)) return false;
        entradas.put(e.chunkId, e);
        gravarAtomico();
        return true;
    }

    // ACK válido de `replica`: acrescenta a cópia e reavalia a durabilidade.
    // Devolve true se o chunk passou a DURAVEL com esta confirmação.
    synchronized boolean confirmar(String chunkId, String replica) {
        EntradaCatalogo e = entradas.get(chunkId);
        if (e == null || !e.replicas.add(replica)) return false;
        boolean passou = false;
        if (e.estado == EntradaCatalogo.Estado.SELADO && e.replicas.size() >= Wire.acksNecessarios(r)) {
            e.estado = EntradaCatalogo.Estado.DURAVEL;
            passou = true;
        }
        gravarAtomico();
        return passou;
    }

    synchronized Set<String> copias(String chunkId) {
        EntradaCatalogo e = entradas.get(chunkId);
        return e == null ? Set.of() : new LinkedHashSet<>(e.replicas);
    }

    synchronized boolean contem(String chunkId) {
        return entradas.containsKey(chunkId);
    }

    synchronized List<EntradaCatalogo> instantaneo() {
        List<EntradaCatalogo> l = new ArrayList<>();
        for (EntradaCatalogo e : entradas.values()) l.add(e.copia());
        return l;
    }

    int r() {
        return r;
    }

    // chamado com o monitor do catálogo
    void gravarAtomico() {
        StringBuilder sb = new StringBuilder();
        for (EntradaCatalogo e : entradas.values()) sb.append(e.linha()).append('\n');
        try {
            Sealed.escreverAtomico(ficheiro, sb.toString().getBytes(StandardCharsets.UTF_8));
        } catch (IOException e) {
            throw new UncheckedIOException("não foi possível gravar " + ficheiro, e);
        }
    }
}
