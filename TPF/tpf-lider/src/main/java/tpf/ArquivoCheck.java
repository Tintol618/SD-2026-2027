package tpf;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.stream.Stream;

// Ferramenta de análise a posteriori (E2-04). Lê apenas ficheiros e escreve um relatório na consola.
//
// Uso: ArquivoCheck <pastaLider> <pastaReplica>... [falhas.txt]
//   <pastaLider>     registos.log, catalogo.txt, eventos-lider.txt e, se existir, referencia/ com o
//                    registos.log e o eventos-lider.txt de uma execução de referência (guardados antes de
//                    apagar o disco do líder)
//   <pastaReplica>   uma pasta dados-<id>, ou uma pasta que contém pastas dados-<id> (e os eventos-<id>.txt)
//   falhas.txt       linhas <replica>;<instante em ms> (quando cada réplica foi terminada)
//
// Secções: 1 durabilidade · 2 replicação final · 3 ocupação · 4 reparações · 5 zero-knowledge · 6 integridade
// (e 7, extra: tempo de um registo até DURAVEL).
final class ArquivoCheck {
    private final List<String> saida = new ArrayList<>();
    private final Path lider;
    private final Map<String, Path> replicas = new TreeMap<>();     // id → dados-<id>
    private Path falhas;
    private final List<String[]> ev = new ArrayList<>();            // eventos do líder: [instante, tipo, detalhe]
    private final List<String[]> evRef = new ArrayList<>();         // eventos da execução de referência

    public static void main(String[] args) throws IOException {
        if (args.length < 2) {
            System.out.println("Uso: ArquivoCheck <pastaLider> <pastaReplica>... [falhas.txt]");
            System.exit(2);
        }
        ArquivoCheck c = new ArquivoCheck(Paths.get(args[0]));
        for (int i = 1; i < args.length; i++) {
            Path p = Paths.get(args[i]);
            if (Files.isRegularFile(p)) c.falhas = p;
            else c.acrescentarReplicas(p);
        }
        c.correr();
        for (String l : c.saida) System.out.println(l);
    }

    ArquivoCheck(Path lider) {
        this.lider = lider;
    }

    void falhasTxt(Path f) {
        this.falhas = f;
    }

    void acrescentarReplicas(Path p) throws IOException {
        String nome = p.getFileName().toString();
        if (nome.startsWith("dados-")) {
            replicas.put(nome.substring(6), p);
            return;
        }
        try (DirectoryStream<Path> ds = Files.newDirectoryStream(p, "dados-*")) {
            for (Path d : ds) if (Files.isDirectory(d)) replicas.put(d.getFileName().toString().substring(6), d);
        }
    }

    List<String> correr() throws IOException {
        Path ref = lider.resolve("referencia");
        boolean temRef = Files.exists(ref.resolve("eventos-lider.txt"));
        // com referência, a história completa do líder são os eventos da referência seguidos dos do líder novo
        if (temRef) lerEventos(ref.resolve("eventos-lider.txt"), ev);
        lerEventos(lider.resolve("eventos-lider.txt"), ev);
        lerEventos(temRef ? ref.resolve("eventos-lider.txt") : lider.resolve("eventos-lider.txt"), evRef);
        int r = fatorR();
        out("ArquivoCheck · líder " + lider.toAbsolutePath().normalize() + " · réplicas " + replicas.keySet() + " · R=" + r);
        durabilidade(ref);
        replicacao(r);
        ocupacao();
        reparacoes();
        zeroKnowledge();
        integridade();
        tempos();
        return saida;
    }

    // ------------------------------------------------------------------ 1. durabilidade

    void durabilidade(Path ref) throws IOException {
        titulo("1. Durabilidade");
        TreeMap<Long, Registo> fin = registos(lider.resolve("registos.log"));
        out("registos.log final: " + fin.size() + " registos" + (fin.isEmpty() ? "" : ", LSN " + fin.firstKey() + ".." + fin.lastKey())
                + "; intervalos em falta no meio: " + intervalos(buracos(fin.keySet())));
        Path refLog = ref.resolve("registos.log");
        if (!Files.exists(refLog)) {
            out("sem execução de referência (" + refLog + "): só se verifica o log final");
            return;
        }
        TreeMap<Long, Registo> rf = registos(refLog);
        // chunks selados e duráveis segundo os eventos da referência
        Map<String, long[]> selados = new HashMap<>();
        Set<String> duraveis = new HashSet<>();
        for (String[] e : evRef) {
            if (e[1].equals("SELADO")) {
                String id = campo(e[2], "chunkId=");
                String[] lsn = campo(e[2], "lsn=").split("\\.\\.");
                if (id != null && lsn.length == 2) selados.put(id, new long[]{Long.parseLong(lsn[0]), Long.parseLong(lsn[1])});
            } else if (e[1].equals("DURAVEL")) {
                duraveis.add(e[2].split(" ")[0]);
            }
        }
        TreeSet<Long> nunca = new TreeSet<>(), semDuravel = new TreeSet<>(), duravelPerdido = new TreeSet<>();
        int diferentes = 0;
        for (Registo x : rf.values()) {
            Registo y = fin.get(x.lsn());
            if (y != null) {
                if (!y.texto().equals(x.texto())) diferentes++;
                continue;
            }
            String chunk = null;
            for (Map.Entry<String, long[]> s : selados.entrySet()) {
                if (x.lsn() >= s.getValue()[0] && x.lsn() <= s.getValue()[1]) { chunk = s.getKey(); break; }
            }
            if (chunk == null) nunca.add(x.lsn());
            else if (duraveis.contains(chunk)) duravelPerdido.add(x.lsn());
            else semDuravel.add(x.lsn());
        }
        out("referência: " + rf.size() + " registos" + (rf.isEmpty() ? "" : ", LSN " + rf.firstKey() + ".." + rf.lastKey()));
        out("em falta no log final: " + (nunca.size() + semDuravel.size() + duravelPerdido.size()));
        out("  nunca selados (chunk aberto):        " + nunca.size() + " " + intervalos(nunca));
        out("  selados sem DURAVEL:                 " + semDuravel.size() + " " + intervalos(semDuravel));
        out("  DURÁVEIS perdidos:                   " + duravelPerdido.size() + " " + intervalos(duravelPerdido));
        out("registos com o mesmo LSN e texto diferente: " + diferentes);
    }

    // ------------------------------------------------------------------ 2. replicação final

    void replicacao(int r) throws IOException {
        titulo("2. Replicação final (cópias de facto nas pastas das réplicas vs catálogo)");
        List<EntradaCatalogo> cat = catalogo();
        Map<String, Set<String>> real = new HashMap<>();
        for (Map.Entry<String, Path> x : replicas.entrySet()) {
            for (String c : chunks(x.getValue())) real.computeIfAbsent(c, k -> new TreeSet<>()).add(x.getKey());
        }
        int menos = 0, igual = 0, mais = 0, difere = 0;
        List<String> exemplos = new ArrayList<>();
        Set<String> conhecidos = new HashSet<>();
        for (EntradaCatalogo e : cat) {
            conhecidos.add(e.chunkId);
            Set<String> tem = real.getOrDefault(e.chunkId, Set.of());
            if (tem.size() < r) menos++;
            else if (tem.size() == r) igual++;
            else mais++;
            if (!tem.equals(new TreeSet<>(e.replicas))) {
                difere++;
                if (exemplos.size() < 8) {
                    exemplos.add(e.chunkId.substring(0, 12) + "… LSN " + e.lsnDe + ".." + e.lsnAte + ": catálogo "
                            + new TreeSet<>(e.replicas) + " · de facto " + tem);
                }
            }
        }
        out("chunks no catálogo: " + cat.size() + " · com < R cópias: " + menos + " · = R: " + igual + " · > R: " + mais);
        out("chunks em que o catálogo difere das pastas: " + difere);
        for (String x : exemplos) out("  " + x);
        int orfaos = 0;
        for (String c : real.keySet()) if (!conhecidos.contains(c)) orfaos++;
        out("chunks nas réplicas que o catálogo não conhece: " + orfaos);
    }

    // ------------------------------------------------------------------ 3. ocupação

    void ocupacao() throws IOException {
        titulo("3. Ocupação");
        List<Double> pct = new ArrayList<>();
        for (Map.Entry<String, Path> x : replicas.entrySet()) {
            long usados = 0;
            for (String c : chunks(x.getValue())) usados += Files.size(x.getValue().resolve(c + ".bin"));
            long quota = -1;
            int recusas = 0;
            Path evr = x.getValue().resolveSibling("eventos-" + x.getKey() + ".txt");
            if (Files.exists(evr)) {
                for (String l : Files.readAllLines(evr, StandardCharsets.UTF_8)) {
                    String[] p = l.split(";", 3);
                    if (p.length < 3) continue;
                    if (p[1].equals("ARRANQUE")) {
                        String q = campo(p[2], "quota=");
                        if (q != null) quota = Long.parseLong(q.split(" ")[0]);
                    }
                    if (p[1].equals("QUOTA")) recusas++;
                }
            }
            double pc = quota > 0 ? 100.0 * usados / quota : Double.NaN;
            if (quota > 0) pct.add(pc);
            out(String.format(Locale.ROOT, "  %-6s usados %10d B · quota %10s · %6s · STORE recusados por QUOTA: %d",
                    x.getKey(), usados, quota > 0 ? quota + " B" : "?", quota > 0 ? String.format(Locale.ROOT, "%.1f %%", pc) : "?", recusas));
        }
        out(String.format(Locale.ROOT, "desvio-padrão das percentagens: %.2f pontos percentuais", desvio(pct)));
    }

    // ------------------------------------------------------------------ 4. reparações

    void reparacoes() throws IOException {
        titulo("4. Reparações");
        if (falhas == null || !Files.exists(falhas)) {
            int n = 0;
            for (String[] e : ev) if (e[1].equals("REPARACAO")) n++;
            out("sem falhas.txt; eventos REPARACAO no total: " + n);
            return;
        }
        List<String[]> fs = new ArrayList<>();
        for (String l : Files.readAllLines(falhas, StandardCharsets.UTF_8)) {
            String[] p = l.trim().split(";");
            if (p.length == 2) fs.add(p);
        }
        fs.sort((a, b) -> Long.compare(Long.parseLong(a[1]), Long.parseLong(b[1])));
        for (int i = 0; i < fs.size(); i++) {
            String id = fs.get(i)[0];
            long tf = Long.parseLong(fs.get(i)[1]);
            long ate = i + 1 < fs.size() ? Long.parseLong(fs.get(i + 1)[1]) : Long.MAX_VALUE;
            long tm = -1;
            for (String[] e : ev) {
                long t = Long.parseLong(e[0]);
                if (t >= tf && ((e[1].equals("MORTA") && e[2].startsWith(id + " ")) || (e[1].equals("ESTADO") && e[2].startsWith(id + " ") && e[2].endsWith("MORTA")))) {
                    tm = t;
                    break;
                }
            }
            long primeira = -1, ultimoAck = -1;
            Set<String> pares = new LinkedHashSet<>(), chunks = new LinkedHashSet<>();
            for (String[] e : ev) {
                long t = Long.parseLong(e[0]);
                if (tm < 0 || t < tm || t >= ate) continue;
                if (e[1].equals("REPARACAO")) {
                    String[] p = e[2].split(";");
                    if (primeira < 0) primeira = t;
                    pares.add(p[0] + " " + p[2]);
                    chunks.add(p[0]);
                }
                if (e[1].equals("ACK")) {
                    String[] p = e[2].split(" ");
                    if (p.length >= 2 && pares.contains(p[0] + " " + p[1])) ultimoAck = t;
                }
            }
            out("falha de " + id + " em t=" + tf + ":");
            out("  MORTA:               " + (tm < 0 ? "não declarada" : "+" + seg(tm - tf)));
            out("  primeira REPARACAO:  " + (primeira < 0 ? "nenhuma" : "+" + seg(primeira - tf) + " (" + seg(primeira - tm) + " depois de MORTA)"));
            out("  último ACK:          " + (ultimoAck < 0 ? "nenhum" : "+" + seg(ultimoAck - tf) + " (duração MORTA → último ACK: " + seg(ultimoAck - tm) + ")"));
            out("  chunks reparados:    " + chunks.size());
        }
    }

    // ------------------------------------------------------------------ 5. zero-knowledge

    static final int JANELA = 9;          // "texto com mais de 8 caracteres"

    void zeroKnowledge() throws IOException {
        titulo("5. Zero-knowledge (texto dos registos em claro nas pastas das réplicas)");
        Set<String> janelas = new HashSet<>();
        TreeMap<Long, Registo> rs = registos(lider.resolve("registos.log"));
        Path ref = lider.resolve("referencia").resolve("registos.log");
        if (Files.exists(ref)) rs.putAll(registos(ref));
        for (Registo r : rs.values()) {
            byte[] t = r.texto().getBytes(StandardCharsets.UTF_8);
            for (int i = 0; i + JANELA <= t.length; i++) janelas.add(new String(t, i, JANELA, StandardCharsets.ISO_8859_1));
        }
        int ficheiros = 0, comTexto = 0;
        long ocorrencias = 0;
        for (Path d : replicas.values()) {
            List<Path> fs;
            try (Stream<Path> s = Files.walk(d)) {
                fs = s.filter(Files::isRegularFile).toList();
            }
            for (Path f : fs) {
                ficheiros++;
                byte[] b = Files.readAllBytes(f);
                long n = 0;
                for (int i = 0; i + JANELA <= b.length; i++) {
                    if (janelas.contains(new String(b, i, JANELA, StandardCharsets.ISO_8859_1))) n++;
                }
                if (n > 0) {
                    comTexto++;
                    ocorrencias += n;
                    out("  texto em claro em " + f + " (" + n + " janelas de " + JANELA + " bytes)");
                }
            }
        }
        out(rs.size() + " registos (" + janelas.size() + " sequências distintas de " + JANELA + " bytes) procurados em "
                + ficheiros + " ficheiros das réplicas: " + ocorrencias + " ocorrências em " + comTexto + " ficheiros");
    }

    // ------------------------------------------------------------------ 6. integridade

    void integridade() {
        titulo("6. Integridade");
        Map<String, int[]> por = new TreeMap<>();      // réplica → [INTEGRIDADE, POSSE_FALHOU, INVENTARIO-EM-FALTA, POSSE ok]
        for (String[] e : ev) {
            int k = switch (e[1]) {
                case "INTEGRIDADE" -> 0;
                case "POSSE_FALHOU" -> 1;
                case "INVENTARIO-EM-FALTA" -> 2;
                case "POSSE" -> 3;
                default -> -1;
            };
            if (k < 0) continue;
            String rep = k == 0 ? (e[2].split(";").length > 1 ? e[2].split(";")[1] : "?") : (e[2].split(" ").length > 1 ? e[2].split(" ")[1] : "?");
            por.computeIfAbsent(rep, x -> new int[4])[k]++;
        }
        if (por.isEmpty()) out("sem eventos INTEGRIDADE, POSSE_FALHOU, INVENTARIO-EM-FALTA nem POSSE");
        for (Map.Entry<String, int[]> x : por.entrySet()) {
            int[] n = x.getValue();
            out(String.format(Locale.ROOT, "  %-6s INTEGRIDADE %d · POSSE_FALHOU %d · INVENTARIO-EM-FALTA %d · POSSE ok %d", x.getKey(), n[0], n[1], n[2], n[3]));
        }
        for (String[] e : ev) {
            if (e[1].equals("INTEGRIDADE") || e[1].equals("POSSE_FALHOU") || e[1].equals("INVENTARIO-EM-FALTA")) {
                out("  t=" + e[0] + " " + e[1] + " " + LeaderBot.resumo(e[2], 110));
            }
        }
    }

    // ------------------------------------------------------------------ 7. extra: registo → DURAVEL

    void tempos() {
        titulo("7. Extra: tempo de um registo até DURAVEL");
        Map<Long, Long> registo = new HashMap<>();
        Map<String, long[]> selado = new HashMap<>();
        Map<String, Long> duravel = new HashMap<>();
        for (String[] e : ev) {
            long t = Long.parseLong(e[0]);
            if (e[1].equals("REGISTO")) {
                String l = campo(e[2], "lsn=");
                if (l != null) registo.put(Long.parseLong(l), t);
            } else if (e[1].equals("SELADO")) {
                String id = campo(e[2], "chunkId=");
                String[] lsn = campo(e[2], "lsn=").split("\\.\\.");
                selado.put(id, new long[]{Long.parseLong(lsn[0]), Long.parseLong(lsn[1])});
            } else if (e[1].equals("DURAVEL")) {
                duravel.putIfAbsent(e[2].split(" ")[0], t);
            }
        }
        double soma = 0;
        long max = 0, n = 0;
        for (Map.Entry<String, Long> d : duravel.entrySet()) {
            long[] lsn = selado.get(d.getKey());
            if (lsn == null) continue;
            for (long l = lsn[0]; l <= lsn[1]; l++) {
                Long t0 = registo.get(l);
                if (t0 == null) continue;
                long dt = d.getValue() - t0;
                soma += dt;
                max = Math.max(max, dt);
                n++;
            }
        }
        out(n == 0 ? "sem registos com REGISTO e DURAVEL nos eventos"
                : String.format(Locale.ROOT, "%d registos: médio %.2f s · máximo %.2f s", n, soma / n / 1000.0, max / 1000.0));
    }

    // ------------------------------------------------------------------ auxiliares

    int fatorR() {
        int r = Integer.getInteger("tpf.r", 3);
        for (String[] e : ev) {
            if (e[1].equals("HUB")) {
                String x = campo(e[2], "R=");
                if (x != null) r = Integer.parseInt(x);
            }
            if (e[1].equals("CONFIG") && e[2].startsWith("R ")) r = Integer.parseInt(e[2].substring(e[2].indexOf("->") + 2).trim());
        }
        return r;
    }

    List<EntradaCatalogo> catalogo() throws IOException {
        List<EntradaCatalogo> l = new ArrayList<>();
        Path f = lider.resolve("catalogo.txt");
        if (!Files.exists(f)) return l;
        for (String x : Files.readAllLines(f, StandardCharsets.UTF_8)) if (!x.isBlank()) l.add(EntradaCatalogo.deLinha(x.trim()));
        return l;
    }

    static List<String> chunks(Path d) throws IOException {
        List<String> l = new ArrayList<>();
        if (!Files.isDirectory(d)) return l;
        try (DirectoryStream<Path> ds = Files.newDirectoryStream(d, "*.bin")) {
            for (Path p : ds) {
                String c = p.getFileName().toString().replace(".bin", "");
                if (c.matches("[0-9a-f]{64}")) l.add(c);
            }
        }
        return l;
    }

    static TreeMap<Long, Registo> registos(Path f) throws IOException {
        TreeMap<Long, Registo> m = new TreeMap<>();
        if (!Files.exists(f)) return m;
        for (String l : Files.readAllLines(f, StandardCharsets.UTF_8)) {
            if (l.isBlank()) continue;
            try {
                Registo r = Registo.deLinha(l);
                m.put(r.lsn(), r);
            } catch (IllegalArgumentException ignorado) { }
        }
        return m;
    }

    static void lerEventos(Path f, List<String[]> l) throws IOException {
        if (!Files.exists(f)) return;
        for (String x : Files.readAllLines(f, StandardCharsets.UTF_8)) {
            String[] p = x.split(";", 3);
            if (p.length == 3 && p[0].matches("\\d+")) l.add(p);
        }
    }

    static String campo(String s, String chave) {
        int i = s.indexOf(chave);
        if (i < 0) return null;
        int f = s.indexOf(';', i);
        return s.substring(i + chave.length(), f < 0 ? s.length() : f);
    }

    static TreeSet<Long> buracos(Set<Long> lsns) {
        TreeSet<Long> b = new TreeSet<>();
        long ant = 0;
        for (long l : new TreeSet<>(lsns)) {
            for (long k = ant + 1; k < l; k++) b.add(k);
            ant = l;
        }
        return b;
    }

    static String intervalos(Set<Long> s) {
        if (s.isEmpty()) return "[]";
        List<String> l = new ArrayList<>();
        long ini = -1, ant = -1;
        for (long x : new TreeSet<>(s)) {
            if (ini < 0) { ini = x; ant = x; continue; }
            if (x == ant + 1) { ant = x; continue; }
            l.add(ini == ant ? "" + ini : ini + ".." + ant);
            ini = ant = x;
        }
        l.add(ini == ant ? "" + ini : ini + ".." + ant);
        return l.toString();
    }

    static double desvio(List<Double> v) {
        if (v.isEmpty()) return 0;
        double m = 0;
        for (double x : v) m += x;
        m /= v.size();
        double s = 0;
        for (double x : v) s += (x - m) * (x - m);
        return Math.sqrt(s / v.size());
    }

    static String seg(long ms) {
        return String.format(Locale.ROOT, "%.1f s", ms / 1000.0);
    }

    private void titulo(String t) {
        out("");
        out("== " + t);
    }

    private void out(String s) {
        saida.add(s);
    }
}
