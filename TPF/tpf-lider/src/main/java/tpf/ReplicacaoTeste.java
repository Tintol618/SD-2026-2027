package tpf;

import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.Signature;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;

// Testes da E2-03 que não precisam de rede: durabilidade, colocação, detetor de falhas, reserva atómica,
// catálogo e prova Ed25519. Correm com LeaderBot --teste.
final class ReplicacaoTeste {
    private static int ok, falhas;

    private ReplicacaoTeste() { }

    static boolean correr() {
        ok = 0;
        falhas = 0;
        System.out.println("--- replicação (E2-03)");
        try {
            durabilidade();
            colocacao();
            distribuicao();
            detetor();
            reservaAtomica();
            catalogo();
            prova();
        } catch (Exception e) {
            System.out.println("FALHA exceção inesperada: " + e);
            falhas++;
        }
        System.out.println(ok + " testes de replicação OK, " + falhas + " falhas");
        return falhas == 0;
    }

    private static void verifica(boolean cond, String nome) {
        System.out.println((cond ? "OK   " : "FALHA ") + nome);
        if (cond) ok++; else falhas++;
    }

    static void durabilidade() {
        verifica(Wire.maioria(3) == 2 && Wire.acksNecessarios(3) == 2, "R=3: maioria 2, ACK para DURAVEL = max(2, 2) = 2");
        verifica(Wire.maioria(5) == 3 && Wire.acksNecessarios(5) == 3, "R=5: maioria 3, ACK para DURAVEL = max(2, 3) = 3");
        verifica(Wire.acksNecessarios(2) == 2 && Wire.acksNecessarios(1) == 2, "R=2 e R=1: W_MIN impõe pelo menos 2 ACK");
    }

    static List<Placement.Candidato> quatro() {
        long mb = 1024 * 1024;
        return List.of(new Placement.Candidato("r8", 8 * mb), new Placement.Candidato("r2", 2 * mb),
                new Placement.Candidato("r4", 4 * mb), new Placement.Candidato("r6", 6 * mb));
    }

    static void colocacao() {
        boolean dentro = true;
        for (int i = 0; i < 2000; i++) {
            double u = Placement.u("c" + i, "r" + (i % 7));
            if (!(u > 0 && u < 1)) dentro = false;
        }
        verifica(dentro, "u = (v + 0.5) / 2^53 está sempre em ]0,1[ (2000 pares)");
        List<String> a = Placement.choose("abc", 70000, 3, quatro(), Set.of());
        List<Placement.Candidato> inv = new ArrayList<>(quatro());
        java.util.Collections.reverse(inv);
        List<String> b = Placement.choose("abc", 70000, 3, inv, Set.of());
        verifica(a.equals(b) && a.size() == 3, "determinística: mesmo chunk e mesmo estado → mesma escolha " + a
                + " (independente da ordem dos candidatos)");
        List<String> c = Placement.choose("abc", 70000, 3, quatro(), Set.of(a.get(0)));
        verifica(!c.contains(a.get(0)) && c.size() == 3, "exclude: " + a.get(0) + " excluída → " + c);
        List<Placement.Candidato> pequena = List.of(new Placement.Candidato("cheia", 70000 + Wire.MARGEM_BYTES - 1),
                new Placement.Candidato("ok", 70000 + Wire.MARGEM_BYTES));
        verifica(Placement.choose("x", 70000, 2, pequena, Set.of()).equals(List.of("ok")),
                "margem: livre < tamanho + MARGEM_BYTES nunca é escolhida");
    }

    // experiência 5: fração de chunks em que cada réplica é a 1.ª escolha, sem reservas
    static Map<String, Double> primeiraEscolha(double alfa, int n) {
        Map<String, Integer> c = new HashMap<>();
        for (int i = 0; i < n; i++) {
            List<String> e = Placement.choose(String.format("%064x", i), 0, 1, quatro(), Set.of(), alfa);
            c.merge(e.get(0), 1, Integer::sum);
        }
        Map<String, Double> f = new HashMap<>();
        for (Placement.Candidato k : quatro()) f.put(k.id(), c.getOrDefault(k.id(), 0) / (double) n);
        return f;
    }

    static void distribuicao() {
        Map<String, Double> f = primeiraEscolha(1.0, 10000);
        verifica(Math.abs(f.get("r8") - 0.40) < 0.02 && Math.abs(f.get("r2") - 0.10) < 0.02
                        && Math.abs(f.get("r4") - 0.20) < 0.02 && Math.abs(f.get("r6") - 0.30) < 0.02,
                "α=1, quotas 8/2/4/6 MB, 10 000 chunks: 1.ª escolha " + pct(f) + " (esperado 40/10/20/30 %)");
        Map<String, Double> f0 = primeiraEscolha(0.0, 10000);
        boolean uniforme = true;
        for (double v : f0.values()) if (Math.abs(v - 0.25) > 0.02) uniforme = false;
        verifica(uniforme, "α=0: 1.ª escolha " + pct(f0) + " (esperado 25 % cada)");
        Map<String, Double> f2 = primeiraEscolha(2.0, 10000);
        // pesos 64/4/16/36 → 53,3/3,3/13,3/30 %
        verifica(Math.abs(f2.get("r8") - 64 / 120.0) < 0.02 && Math.abs(f2.get("r2") - 4 / 120.0) < 0.02,
                "α=2: 1.ª escolha " + pct(f2) + " (esperado 53/3/13/30 %)");
    }

    static String pct(Map<String, Double> f) {
        StringBuilder sb = new StringBuilder();
        for (Placement.Candidato k : quatro()) {
            sb.append(k.id()).append('=').append(String.format(Locale.ROOT, "%.1f%%", 100 * f.get(k.id()))).append(' ');
        }
        return sb.toString().trim();
    }

    static void detetor() {
        HeartbeatMonitor m = new HeartbeatMonitor(6000, 10000);
        boolean antes = m.estado(0) == HeartbeatMonitor.Estado.MORTA;
        m.heartbeat(1000);
        verifica(antes && m.estado(7000) == HeartbeatMonitor.Estado.VIVA && m.estado(7001) == HeartbeatMonitor.Estado.SUSPEITA
                        && m.estado(11000) == HeartbeatMonitor.Estado.SUSPEITA && m.estado(11001) == HeartbeatMonitor.Estado.MORTA,
                "detetor: sem HB → MORTA; ≤6 s VIVA; ≤10 s SUSPEITA; depois MORTA");
    }

    // critério: dois chunks selados ao mesmo tempo não ultrapassam o espaço livre de uma réplica
    static void reservaAtomica() throws InterruptedException {
        long t = 70000;
        ReplicaRegistry reg = new ReplicaRegistry((a, b) -> { });
        reg.onHeartbeat("r1", 0, 5 * t + Wire.MARGEM_BYTES, System.currentTimeMillis());   // cabem exatamente 5
        int threads = 16, porThread = 20;
        AtomicInteger escolhida = new AtomicInteger();
        CountDownLatch go = new CountDownLatch(1), fim = new CountDownLatch(threads);
        for (int k = 0; k < threads; k++) {
            int kk = k;
            new Thread(() -> {
                try {
                    go.await();
                    for (int i = 0; i < porThread; i++) {
                        if (!reg.reserveAndChoose("c" + kk + "-" + i, t, 1, Set.of()).isEmpty()) escolhida.incrementAndGet();
                    }
                } catch (InterruptedException ignorado) {
                } finally {
                    fim.countDown();
                }
            }).start();
        }
        go.countDown();
        fim.await();
        ReplicaRegistry.Info i = reg.instantaneo().get(0);
        verifica(escolhida.get() == 5 && i.reservados == 5 * t,
                "reserveAndChoose atómica: 16 threads × 20 chunks de 70 000 B numa réplica com espaço para 5 → "
                        + escolhida.get() + " escolhas, reservados=" + i.reservados);
        for (int k = 0; k < 3; k++) reg.confirmarReserva("r1", t);
        reg.libertar("r1", t);
        i = reg.instantaneo().get(0);
        verifica(i.usados == 3 * t && i.reservados == t && i.livre() == Wire.MARGEM_BYTES + t,
                "3 ACK → reservados passam a usados; 1 timeout → reserva libertada (livre=" + i.livre() + ")");
        verifica(reg.reserveAndChoose("depois", t, 1, Set.of()).size() == 1
                        && reg.reserveAndChoose("depois2", t, 1, Set.of()).isEmpty(),
                "depois do ACK o espaço livre continua correto: cabe exatamente mais 1");
    }

    static void catalogo() throws Exception {
        Path dir = Files.createTempDirectory("tpf-cat");
        Path f = dir.resolve("catalogo.txt");
        Catalog c = Catalog.carregar(f, 3);
        String id = "a".repeat(64);
        c.adicionar(new EntradaCatalogo(id, 1, 10, 4112));
        boolean d1 = c.confirmar(id, "r1");
        boolean d2 = c.confirmar(id, "r2");
        boolean d3 = c.confirmar(id, "r3");
        verifica(!d1 && d2 && !d3, "catálogo: SELADO com 1 ACK, DURAVEL com o 2.º (R=3), o 3.º não muda o estado");
        verifica(!c.confirmar(id, "r2") && c.copias(id).size() == 3, "ACK repetido não conta duas vezes");
        Catalog d = Catalog.carregar(f, 3);
        EntradaCatalogo e = d.instantaneo().get(0);
        verifica(Files.readString(f).trim().equals(id + ";1;10;4112;r1,r2,r3;DURAVEL") && e.estado == EntradaCatalogo.Estado.DURAVEL
                        && !Files.exists(dir.resolve("catalogo.txt.tmp")),
                "catalogo.txt reescrito atomicamente e recarregado igual: " + Files.readString(f).trim().replace(id, "aaa…"));
        Catalog r5 = Catalog.carregar(dir.resolve("r5.txt"), 5);
        r5.adicionar(new EntradaCatalogo(id, 1, 1, 1));
        r5.confirmar(id, "a");
        boolean dd = r5.confirmar(id, "b");
        verifica(!dd && r5.confirmar(id, "c"), "R=5: DURAVEL só ao 3.º ACK (maioria)");
    }

    static void prova() throws Exception {
        KeyPairGenerator g = KeyPairGenerator.getInstance("Ed25519");
        KeyPair kp = g.generateKeyPair(), outra = g.generateKeyPair();
        String nonce = "bm9uY2U=";
        byte[] sig = assinar(kp, "r1", nonce);
        verifica(PubSubHub.verificarProva(kp.getPublic(), "r1", nonce, sig), "PROVA Ed25519 válida");
        verifica(!PubSubHub.verificarProva(outra.getPublic(), "r1", nonce, sig), "PROVA verificada com outra chave → recusada");
        verifica(!PubSubHub.verificarProva(kp.getPublic(), "r2", nonce, sig), "PROVA de r1 usada como r2 → recusada");
        verifica(!PubSubHub.verificarProva(kp.getPublic(), "r1", "b3V0cm8=", sig), "PROVA de outro nonce (repetição) → recusada");
        String pub = java.util.Base64.getEncoder().encodeToString(kp.getPublic().getEncoded());
        verifica(PubSubHub.verificarProva(PubSubHub.chavePublica(pub), "r1", nonce, sig), "chave pública X.509 em Base64 (formato de replicas.txt)");
    }

    static byte[] assinar(KeyPair kp, String id, String nonceB64) throws Exception {
        Signature s = Signature.getInstance("Ed25519");
        s.initSign(kp.getPrivate());
        s.update(PubSubHub.textoProva(id, nonceB64));
        return s.sign();
    }
}
