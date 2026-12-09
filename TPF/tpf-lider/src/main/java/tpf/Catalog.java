package tpf;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

// Catálogo do líder: onde estão as cópias de cada chunk. Em claro só existe no líder; as réplicas recebem-no
// apenas como manifesto cifrado (E2-04).
// Cada alteração reescreve catalogo.txt de forma atómica (temporário + fsync + ATOMIC_MOVE): um líder que
// morra a meio deixa sempre a versão anterior ou a nova, nunca metade.
//
// Sincronização: todos os métodos que leem ou alteram as entradas são synchronized no próprio catálogo, e
// nenhum chama outro componente com o monitor seguro (copiasNaoMortas copia primeiro e consulta o registo
// de réplicas depois). É usado pelo Replicador (ACK), pelo Reconciler, pela Recovery e pelo /estado.
final class Catalog {
    private final Path ficheiro;
    private volatile int r;
    private final Map<String, EntradaCatalogo> entradas = new LinkedHashMap<>();
    private long alteracoes;           // incrementado a cada gravação: o reconciliador publica o manifesto quando muda

    private Catalog(Path ficheiro, int r) {
        this.ficheiro = ficheiro;
        this.r = r;
    }

    // carregado no arranque do líder (vazio se o ficheiro não existir)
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
        boolean passou = reavaliar(e);
        gravarAtomico();
        return passou;
    }

    // E2-04: cópia conhecida por INVENTARIO (regresso de uma réplica, recuperação total)
    synchronized boolean adicionarReplica(String chunkId, String replica) {
        EntradaCatalogo e = entradas.get(chunkId);
        if (e == null || !e.replicas.add(replica)) return false;
        reavaliar(e);
        gravarAtomico();
        return true;
    }

    // E2-04: cópia retirada (DELETE de excesso, POSSE_FALHOU, INTEGRIDADE, réplica MORTA ou em falta no inventário)
    synchronized boolean removerReplica(String chunkId, String replica) {
        EntradaCatalogo e = entradas.get(chunkId);
        if (e == null || !e.replicas.remove(replica)) return false;
        gravarAtomico();
        return true;
    }

    // todas as cópias de uma réplica (MORTA ou removida); devolve quantas
    synchronized int removerReplicaDeTodos(String replica) {
        int n = 0;
        for (EntradaCatalogo e : entradas.values()) if (e.replicas.remove(replica)) n++;
        if (n > 0) gravarAtomico();
        return n;
    }

    // DURAVEL não regride: é um facto sobre o passado (o chunk chegou a ter as confirmações exigidas)
    private boolean reavaliar(EntradaCatalogo e) {
        if (e.estado == EntradaCatalogo.Estado.SELADO && e.replicas.size() >= Wire.acksNecessarios(r)) {
            e.estado = EntradaCatalogo.Estado.DURAVEL;
            return true;
        }
        return false;
    }

    synchronized Set<String> copias(String chunkId) {
        EntradaCatalogo e = entradas.get(chunkId);
        return e == null ? new LinkedHashSet<>() : new LinkedHashSet<>(e.replicas);
    }

    // cópias que contam para R: em réplicas VIVA ou SUSPEITA. Copia sob o monitor do catálogo e só depois
    // consulta o registo de réplicas, para os dois monitores nunca ficarem seguros ao mesmo tempo.
    Set<String> copiasNaoMortas(String chunkId, ReplicaRegistry reg) {
        Set<String> c = copias(chunkId);
        if (Wire.falha("soVivas")) c.removeIf(id -> reg.estado(id) != HeartbeatMonitor.Estado.VIVA);   // falha 4
        else c.removeIf(id -> reg.estado(id) == HeartbeatMonitor.Estado.MORTA);
        return c;
    }

    synchronized boolean contem(String chunkId) {
        return entradas.containsKey(chunkId);
    }

    synchronized EntradaCatalogo entrada(String chunkId) {
        EntradaCatalogo e = entradas.get(chunkId);
        return e == null ? null : e.copia();
    }

    // os chunks com algum LSN em [lsnDe, lsnAte], por ordem de LSN
    synchronized List<EntradaCatalogo> chunksEntre(long lsnDe, long lsnAte) {
        List<EntradaCatalogo> l = new ArrayList<>();
        for (EntradaCatalogo e : entradas.values()) if (e.lsnAte >= lsnDe && e.lsnDe <= lsnAte) l.add(e.copia());
        l.sort(Comparator.comparingLong(e -> e.lsnDe));
        return l;
    }

    synchronized List<EntradaCatalogo> instantaneo() {
        List<EntradaCatalogo> l = new ArrayList<>();
        for (EntradaCatalogo e : entradas.values()) l.add(e.copia());
        return l;
    }

    synchronized long alteracoes() {
        return alteracoes;
    }

    int r() {
        return r;
    }

    // /config r <n>: o reconciliador converge para o novo valor
    synchronized void setR(int novo) {
        if (novo < 1) throw new IllegalArgumentException("R tem de ser >= 1");
        r = novo;
        alteracoes++;
    }

    // recuperação total: o catálogo passa a ser o reconstruído a partir do manifesto
    synchronized void substituir(List<EntradaCatalogo> novas) {
        entradas.clear();
        for (EntradaCatalogo e : novas) entradas.put(e.chunkId, e.copia());
        gravarAtomico();
    }

    // chamado com o monitor do catálogo
    void gravarAtomico() {
        alteracoes++;
        StringBuilder sb = new StringBuilder();
        for (EntradaCatalogo e : entradas.values()) sb.append(e.linha()).append('\n');
        try {
            Sealed.escreverAtomico(ficheiro, sb.toString().getBytes(StandardCharsets.UTF_8));
        } catch (IOException e) {
            throw new UncheckedIOException("não foi possível gravar " + ficheiro, e);
        }
    }

    // ------------------------------------------------------------------ manifesto (E2-04)
    // Formato em claro (UTF-8), depois cifrado com ChunkCrypto como um chunk:
    //   TPFM;1;<versao>;<n>\n
    //   n linhas de catalogo.txt (chunkId;lsnDe;lsnAte;tamanho;replicas;estado)\n
    //   padding com 0x00 até ao múltiplo seguinte de PAD_BYTES
    // A versão vai também dentro do texto cifrado: a versão que viaja à vista na mensagem MANIFESTO só serve
    // à réplica para decidir o que guarda, e o líder só confia na que está autenticada pela tag GCM.

    static final String MAGIC_MANIFESTO = "TPFM";

    synchronized byte[] paraManifesto(long versao) {
        StringBuilder sb = new StringBuilder();
        sb.append(MAGIC_MANIFESTO).append(";1;").append(versao).append(';').append(entradas.size()).append('\n');
        for (EntradaCatalogo e : entradas.values()) sb.append(e.linha()).append('\n');
        byte[] b = sb.toString().getBytes(StandardCharsets.UTF_8);
        int resto = b.length % Wire.PAD_BYTES;
        return resto == 0 ? b : Arrays.copyOf(b, b.length + Wire.PAD_BYTES - resto);
    }

    record ConteudoManifesto(long versao, List<EntradaCatalogo> entradas) { }

    static ConteudoManifesto deManifesto(byte[] claro) {
        int fim = claro.length;
        while (fim > 0 && claro[fim - 1] == 0) fim--;                 // tira o padding
        String[] linhas = new String(claro, 0, fim, StandardCharsets.UTF_8).split("\n");
        String[] cab = linhas[0].split(";", -1);
        if (cab.length != 4 || !cab[0].equals(MAGIC_MANIFESTO) || !cab[1].equals("1")) {
            throw new IllegalArgumentException("não é um manifesto (cabeçalho «" + LeaderBot.resumo(linhas[0], 30) + "»)");
        }
        long versao = Long.parseLong(cab[2]);
        int n = Integer.parseInt(cab[3]);
        List<EntradaCatalogo> l = new ArrayList<>();
        for (int i = 1; i < linhas.length; i++) if (!linhas[i].isBlank()) l.add(EntradaCatalogo.deLinha(linhas[i]));
        if (l.size() != n) throw new IllegalArgumentException("manifesto com " + l.size() + " entradas (cabeçalho diz " + n + ")");
        return new ConteudoManifesto(versao, l);
    }
}
