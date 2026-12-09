package tpf;

import java.io.File;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

// Ensaios automáticos da E2-03 (experiências 1 a 9 do enunciado), sem Discord:
//   o líder corre neste processo (Lider.arrancar, como no LeaderBot); as réplicas são processos reais
//   (tpf-replica.jar); as tentativas maliciosas usam um cliente WebSocket escrito à mão (Cliente).
//
// Uso (numa pasta vazia):  java -Dtpf.chunkMaxBytes=8192 -cp tpf-lider.jar tpf.Ensaios <caminho/tpf-replica.jar>
// Resultado na consola e em ensaios-E2-03.txt.
final class Ensaios {
    private static Path jarReplica;
    private static Lider lider;
    private static final List<String> eventos = new CopyOnWriteArrayList<>();
    private static final Map<String, Process> replicas = new LinkedHashMap<>();
    private static final List<String> relatorio = new ArrayList<>();
    private static int ok, falhas;
    private static final String URL = "ws://localhost:" + Wire.PORTO;
    private static final long MB = 1024 * 1024;

    public static void main(String[] args) throws Exception {
        if (args.length != 1) {
            System.out.println("Uso: java -Dtpf.chunkMaxBytes=8192 -cp tpf-lider.jar tpf.Ensaios <tpf-replica.jar>");
            System.exit(2);
        }
        jarReplica = Paths.get(args[0]).toAbsolutePath();
        long t0 = System.currentTimeMillis();
        try {
            arrancarLider();
            exp1Tokens();
            exp4Rajada();
            exp9AckAlheio();
            exp2Estados();
            exp6Subreplicado();
            exp7Quota();
            exp8HashErrado();
            exp3LiderDesligado();
            exp5Distribuicao();
            removerReplica();
            confidencialidade();
        } catch (Throwable e) {
            linha("FALHA", "ensaio interrompido: " + e);
            e.printStackTrace();
            falhas++;
        } finally {
            for (Process p : replicas.values()) p.destroyForcibly();
            if (lider != null) lider.fechar();
        }
        linha("", ok + " verificações OK, " + falhas + " falhas, " + (System.currentTimeMillis() - t0) / 1000 + " s");
        Files.write(Paths.get("ensaios-E2-03.txt"), relatorio, StandardCharsets.UTF_8);
        System.exit(falhas == 0 ? 0 : 1);
    }

    // ------------------------------------------------------------------ experiências

    // 1. três réplicas com tokens diferentes; token reutilizado, expirado e PROVA com outra chave recusados
    //    (critérios 1, 2 e 3)
    static void exp1Tokens() throws Exception {
        titulo("Experiência 1 — registo com token, desafio-resposta Ed25519 e violações do protocolo");
        String t1 = lider.gerarToken(), t2 = lider.gerarToken(), t3 = lider.gerarToken();
        replica("r1", 8 * MB, t1);
        replica("r2", 8 * MB, t2);
        replica("r3", 8 * MB, t3);
        verifica(esperar(() -> viva("r1") && viva("r2") && viva("r3"), 15000), "r1, r2 e r3 registadas com tokens diferentes e VIVA");
        String rep = Files.readString(Wire.REPLICAS);
        verifica(rep.contains("r1;") && rep.contains("r2;") && rep.contains("r3;"), "replicas.txt tem r1, r2 e r3 (id;chavePublicaB64)");

        int n = eventos.size();
        replica("r9", 8 * MB, t1);
        verifica(esperar(() -> depois(n, "ERRO", "token já usado"), 5000), "token de r1 reutilizado por r9 → recusado (" + ultimo("ERRO") + ")");
        parar("r9");

        String t4 = lider.gerarToken();
        synchronized (lider.hub) {
            lider.hub.tokens.put(t4, System.currentTimeMillis() - Wire.TOKEN_VALIDADE_MS - 60000);   // gerado há 11 min
        }
        int n2 = eventos.size();
        replica("r8", 8 * MB, t4);
        verifica(esperar(() -> depois(n2, "ERRO", "token expirado"), 5000), "token com mais de 10 min → recusado (" + ultimo("ERRO") + ")");
        parar("r8");
        verifica(!Files.readString(Wire.REPLICAS).contains("r9;") && !Files.readString(Wire.REPLICAS).contains("r8;"),
                "r9 e r8 não ficaram em replicas.txt");

        // PROVA assinada com outra chave: recusada e o token NÃO é consumido
        KeyPair a = par(), b = par();
        String t5 = lider.gerarToken();
        Cliente c = Cliente.ligar();
        c.enviar("OLA;rx;" + pub(a) + ";" + t5);
        String nonce = c.esperar("DESAFIO;").substring(8);
        c.enviar("PROVA;rx;" + assinar(b, "rx", nonce));
        verifica(c.esperarFecho() && ultimo("ERRO").contains("PROVA inválida"), "PROVA assinada com outra chave → recusada e desligada");
        verifica(!Files.readString(Wire.REPLICAS).contains("rx;"), "rx não ficou em replicas.txt");
        Cliente c2 = Cliente.ligar();
        c2.enviar("OLA;rx;" + pub(a) + ";" + t5);
        String nonce2 = c2.esperar("DESAFIO;").substring(8);
        c2.enviar("PROVA;rx;" + assinar(a, "rx", nonce2));
        verifica(c2.esperar("OK;").equals("OK;rx") && Files.readString(Wire.REPLICAS).contains("rx;"),
                "o mesmo token ainda serve depois da PROVA falhada: só é consumido depois de uma PROVA válida");
        c2.fechar();

        titulo("Critério 2 — religação só com OLA;<id>, repetição da PROVA, outra chave, outro id");
        Cliente d = Cliente.ligar();
        d.enviar("OLA;rx");
        String n3 = d.esperar("DESAFIO;").substring(8);
        String provaAntiga = "PROVA;rx;" + assinar(a, "rx", n3);
        d.enviar(provaAntiga);
        verifica(d.esperar("OK;").equals("OK;rx"), "réplica registada volta a ligar só com OLA;rx + desafio-resposta");
        d.fechar();
        Cliente e = Cliente.ligar();
        e.enviar("OLA;rx");
        e.esperar("DESAFIO;");
        e.enviar(provaAntiga);
        verifica(e.esperarFecho() && ultimo("ERRO").contains("PROVA inválida"), "PROVA de uma ligação anterior (repetição) → recusada");
        Cliente f = Cliente.ligar();
        f.enviar("OLA;rx");
        String n4 = f.esperar("DESAFIO;").substring(8);
        f.enviar("PROVA;rx;" + assinar(b, "rx", n4));
        verifica(f.esperarFecho(), "PROVA de rx assinada com outra chave → recusada");
        Cliente g = Cliente.ligar();
        g.enviar("OLA;rx");
        String n5 = g.esperar("DESAFIO;").substring(8);
        g.enviar("PROVA;rx;" + assinar(a, "r1", n5));
        verifica(g.esperarFecho(), "PROVA assinada sobre outro id (r1) → recusada");
        Cliente h = Cliente.ligar();
        h.enviar("OLA;rx;" + pub(b) + ";" + lider.gerarToken());
        verifica(h.esperarFecho() && ultimo("ERRO").contains("chave diferente"), "OLA de rx com uma chave diferente da registada → recusado");

        titulo("Critério 3 — mensagens antes da PROVA e tópicos de outra réplica");
        Cliente i = Cliente.ligar();
        i.enviar("SUB;tpf-ctl");
        verifica(i.esperarFecho() && ultimo("ERRO").contains("SUB antes"), "SUB antes da PROVA → desligado + ERRO");
        Cliente j = Cliente.ligar();
        j.enviar("PUB;tpf-lider;HB;r1;0;1");
        verifica(j.esperarFecho() && ultimo("ERRO").contains("PUB antes"), "PUB antes da PROVA → desligado + ERRO");
        Cliente k = Cliente.ligar();
        k.enviar("PROVA;rx;AAAA");
        verifica(k.esperarFecho() && ultimo("ERRO").contains("PROVA sem DESAFIO"), "PROVA sem DESAFIO → desligado + ERRO");
        Cliente l = autenticar("rx", a);
        l.enviar("OLA;rx");
        verifica(l.esperarFecho() && ultimo("ERRO").contains("segundo OLA"), "segundo OLA na mesma ligação → desligado + ERRO");
        Cliente m = autenticar("rx", a);
        m.enviar("SUB;tpf-r-r1");
        verifica(m.esperarFecho() && ultimo("ERRO").contains("subscrever «tpf-r-r1»"), "rx subscreve tpf-r-r1 → desligado + ERRO");
        Cliente o = autenticar("rx", a);
        o.enviar("PUB;tpf-r-r1;STORE;x;y;z");
        verifica(o.esperarFecho() && ultimo("ERRO").contains("publicar em «tpf-r-r1»"), "rx publica em tpf-r-r1 → desligado + ERRO");
        chaveRx = a;
    }

    private static KeyPair chaveRx;

    // 4. com 3 réplicas vivas, 50 registos: todos os chunks DURAVEL com 3 cópias; SHA-256 de cada .bin = nome
    static void exp4Rajada() throws Exception {
        titulo("Experiência 4 — 50 registos com 3 réplicas vivas");
        List<String> antes = ids();
        rajada(50);
        List<EntradaCatalogo> novos = novos(antes);
        verifica(!novos.isEmpty() && esperar(() -> novos(antes).stream().allMatch(e -> e.replicas.size() == 3), 15000),
                novos.size() + " chunks selados, todos com 3 cópias");
        List<EntradaCatalogo> fim = novos(antes);
        verifica(fim.stream().allMatch(e -> e.estado == EntradaCatalogo.Estado.DURAVEL), "todos DURAVEL");
        verifica(fim.stream().allMatch(e -> e.replicas.size() == 3 && e.replicas.stream().distinct().count() == 3), "3 réplicas distintas por chunk");
        int bins = 0;
        boolean iguais = true;
        for (String r : List.of("r1", "r2", "r3")) {
            for (Path p : bins(r)) {
                bins++;
                if (!sha256(Files.readAllBytes(p)).equals(p.getFileName().toString().replace(".bin", ""))) iguais = false;
            }
        }
        verifica(iguais && bins >= 3 * fim.size(), "SHA-256 dos " + bins + " .bin das réplicas = nome do ficheiro");
        verifica(consistente(), "catalogo.txt consistente com os ficheiros das réplicas");
    }

    // 9. uma réplica envia um ACK com o id de outra
    static void exp9AckAlheio() throws Exception {
        titulo("Experiência 9 — ACK com o id de outra réplica");
        EntradaCatalogo e = lider.catalogo.instantaneo().get(lider.catalogo.instantaneo().size() - 1);
        Cliente c = autenticar("rx", chaveRx);
        int n = eventos.size();
        c.enviar("PUB;tpf-lider;ACK;r1;" + e.chunkId + ";" + e.chunkId);
        verifica(esperar(() -> depois(n, "ACK-REJEITADO", "diferente-do-da-ligacao"), 3000),
                "rx envia ACK;r1;… → rejeitado (" + ultimo("ACK-REJEITADO") + ")");
        int n2 = eventos.size();
        c.enviar("PUB;tpf-lider;ACK;rx;" + e.chunkId + ";" + e.chunkId);
        verifica(esperar(() -> depois(n2, "ACK-REJEITADO", "sem-STORE"), 3000), "rx confirma um chunk que nunca recebeu → rejeitado (sem STORE)");
        c.fechar();
    }

    // 2. matar uma réplica: VIVA → SUSPEITA → MORTA; relançada: VIVA e INVENTARIO
    static void exp2Estados() throws Exception {
        titulo("Experiência 2 — detetor de falhas por heartbeats");
        long t = System.currentTimeMillis();
        parar("r3");
        verifica(esperar(() -> estado("r3") == HeartbeatMonitor.Estado.SUSPEITA, 9000),
                "r3 morta → SUSPEITA ao fim de " + (System.currentTimeMillis() - t) + " ms (≈ 6 s sem HB)");
        verifica(esperar(() -> estado("r3") == HeartbeatMonitor.Estado.MORTA, 9000),
                "→ MORTA ao fim de " + (System.currentTimeMillis() - t) + " ms (≈ 10 s sem HB)");
        String est = lider.estado();
        verifica(est.contains("`r3` **MORTA**"), "/estado mostra r3 MORTA");
        int n = eventos.size();
        replica("r3", 8 * MB, null);
        verifica(esperar(() -> viva("r3"), 10000), "r3 relançada (só OLA;r3) → VIVA");
        verifica(esperar(() -> depois(n, "INVENTARIO", "r3 "), 5000), "INVENTARIO de r3: " + ultimo("INVENTARIO"));
    }

    // 6. com 2 réplicas vivas: DURAVEL e subreplicado (2/3); com 1: SELADO e subreplicado (1/3)
    static void exp6Subreplicado() throws Exception {
        titulo("Experiência 6 — menos de R réplicas vivas");
        parar("r3");
        esperar(() -> estado("r3") == HeartbeatMonitor.Estado.MORTA, 15000);
        List<String> antes = ids();
        rajada(5);
        esperar(() -> !novos(antes).isEmpty() && lider.replicador.emCurso() == 0, 25000);
        List<EntradaCatalogo> dois = novos(antes);
        verifica(!dois.isEmpty() && dois.stream().allMatch(e -> e.estado == EntradaCatalogo.Estado.DURAVEL && e.replicas.size() == 2),
                "2 réplicas vivas: " + resumo(dois) + " → DURAVEL e subreplicados (2/3)");
        verifica(lider.estado().matches("(?s).*< R [1-9].*"), "/estado conta-os como subreplicados (< R)");
        parar("r2");
        esperar(() -> estado("r2") == HeartbeatMonitor.Estado.MORTA, 15000);
        List<String> antes2 = ids();
        rajada(5);
        esperar(() -> !novos(antes2).isEmpty() && lider.replicador.emCurso() == 0, 25000);
        List<EntradaCatalogo> um = novos(antes2);
        verifica(!um.isEmpty() && um.stream().allMatch(e -> e.estado == EntradaCatalogo.Estado.SELADO && e.replicas.size() == 1),
                "1 réplica viva: " + resumo(um) + " → SELADO e subreplicados (1/3)");
        replica("r2", 8 * MB, null);
        replica("r3", 8 * MB, null);
        verifica(esperar(() -> viva("r2") && viva("r3"), 10000), "r2 e r3 de volta (VIVA)");
    }

    // 7. réplica com quota muito pequena: nunca escolhida; um STORE que não cabe → QUOTA
    static void exp7Quota() throws Exception {
        titulo("Experiência 7 — quota pequena");
        replica("rq", 5000, lider.gerarToken());
        esperar(() -> viva("rq"), 10000);
        List<String> antes = ids();
        rajada(20);
        esperar(() -> !novos(antes).isEmpty() && lider.replicador.emCurso() == 0, 25000);
        List<EntradaCatalogo> nv = novos(antes);
        verifica(!nv.isEmpty() && nv.stream().noneMatch(e -> e.replicas.contains("rq")) && !eventosCom("STORE", "-> rq"),
                "rq (quota 5000 B) nunca é escolhida em " + nv.size() + " chunks (livre < tamanho + MARGEM_BYTES)");
        EntradaCatalogo e = nv.get(0);
        Sealed s = Sealed.ler(Wire.SELADOS, e.chunkId);
        String store = "STORE;" + e.chunkId + ";" + Base64.getEncoder().encodeToString((s.hdr() + "\n").getBytes(StandardCharsets.UTF_8))
                + ";" + Base64.getEncoder().encodeToString(s.cifrado);
        lider.hub.publish(Wire.topicoReplica("rq"), store);       // enviado à força, só para o ensaio
        verifica(esperar(() -> ficheiroContem(Paths.get("eventos-rq.txt"), ";QUOTA;"), 5000),
                "STORE forçado de " + s.cifrado.length + " B para rq → QUOTA em eventos-rq.txt, sem ACK");
        parar("rq");
    }

    // 8. com 4 réplicas, uma responde com hash errado: ACK rejeitado, DURAVEL com 2, nova ronda na 4.ª
    static void exp8HashErrado() throws Exception {
        titulo("Experiência 8 — réplica com hash errado (falha introduzida)");
        replica("rf", 8 * MB, lider.gerarToken(), "-Dtpf.falha=hash");
        esperar(() -> viva("rf"), 10000);
        List<String> antes = ids();
        rajada(120);
        esperar(() -> !novos(antes).isEmpty() && lider.replicador.emCurso() == 0, 40000);
        List<EntradaCatalogo> nv = novos(antes);
        List<EntradaCatalogo> comRf = new ArrayList<>();
        for (EntradaCatalogo e : nv) if (eventosCom("STORE", e.chunkId + " -> rf")) comRf.add(e);
        verifica(!comRf.isEmpty() && comRf.stream().allMatch(e -> eventosCom("ACK-REJEITADO", e.chunkId + " rf hash")),
                comRf.size() + " de " + nv.size() + " chunks enviados a rf: todos os ACK de rf rejeitados (hash-diferente-do-chunkId)");
        verifica(comRf.stream().allMatch(e -> eventosCom("DURAVEL", e.chunkId + " (2 ACK")),
                "esses chunks passaram a DURAVEL com os 2 ACK das outras réplicas");
        verifica(comRf.stream().allMatch(e -> eventosCom("RONDA", e.chunkId + " 2")), "houve uma 2.ª ronda (RONDA <chunkId> 2)");
        verifica(nv.stream().allMatch(e -> e.replicas.size() == 3 && !e.replicas.contains("rf")),
                "no fim todos têm 3 cópias, nenhuma em rf: a 3.ª foi para a réplica que faltava");
        parar("rf");
    }

    // 3. líder desligado: intervalos de religação; catálogo sobrevive ao reinício
    static void exp3LiderDesligado() throws Exception {
        titulo("Experiência 3 — líder desligado e religação com backoff exponencial");
        List<EntradaCatalogo> antes = lider.catalogo.instantaneo();
        long linhas = Files.lines(Paths.get("eventos-r1.txt")).count();
        lider.fechar();
        lider = null;
        Thread.sleep(17000);
        lider = Lider.arrancar(Ensaios::evento);
        List<String> religar = new ArrayList<>();
        try (var s = Files.lines(Paths.get("eventos-r1.txt")).skip(linhas)) {
            s.filter(x -> x.contains(";RELIGAR;")).forEach(x -> religar.add(x.substring(x.lastIndexOf(';') + 1)));
        }
        verifica(religar.size() >= 4 && religar.subList(0, 4).equals(List.of("1000", "2000", "4000", "8000")),
                "intervalos de religação de r1: " + religar + " ms (1 s, 2 s, 4 s, 8 s, …)");
        verifica(esperar(() -> viva("r1") && viva("r2") && viva("r3"), 20000), "r1, r2 e r3 voltam a ligar ao líder reiniciado (VIVA)");
        List<EntradaCatalogo> depois = lider.catalogo.instantaneo();
        boolean igual = antes.size() == depois.size();
        for (int i = 0; igual && i < antes.size(); i++) igual = antes.get(i).linha().equals(depois.get(i).linha());
        verifica(igual, "catalogo.txt sobreviveu ao reinício: " + depois.size() + " chunks, todas as linhas iguais");
        verifica(esperar(() -> List.of("r1", "r2", "r3").stream().allMatch(r -> eventos.stream().anyMatch(x ->
                        x.startsWith("INVENTARIO;" + r + " ") && x.contains("desconhecidosApagados=0;emFalta=0"))), 5000),
                "INVENTARIO de r1, r2 e r3 consistente com o catálogo (0 em falta, 0 a mais)");
        verifica(consistente(), "catálogo consistente com os ficheiros das réplicas depois do reinício");
    }

    // 5. distribuição da 1.ª escolha com quotas 8, 2, 4 e 6 MB e α = 0, 1, 2
    static void exp5Distribuicao() {
        titulo("Experiência 5 — distribuição da colocação (10 000 chunkId, Placement.choose sem reservas)");
        for (double alfa : new double[]{0, 1, 2}) {
            Map<String, Double> f = ReplicacaoTeste.primeiraEscolha(alfa, 10000);
            linha("     ", "α=" + (int) alfa + ": " + ReplicacaoTeste.pct(f));
        }
        Map<String, Double> f = ReplicacaoTeste.primeiraEscolha(1, 10000);
        verifica(Math.abs(f.get("r8") - 0.4) < 0.02 && Math.abs(f.get("r2") - 0.1) < 0.02, "α=1: ≈40 % para a de 8 MB e ≈10 % para a de 2 MB");
    }

    // /replica-remover com a réplica ligada
    static void removerReplica() throws Exception {
        titulo("/replica-remover");
        Cliente c = autenticar("rx", chaveRx);
        verifica(lider.remover("rx") && c.esperarFecho() && !Files.readString(Wire.REPLICAS).contains("rx;"),
                "rx removida: chave revogada (fora de replicas.txt) e desligada");
        Cliente d = Cliente.ligar();
        d.enviar("OLA;rx");
        verifica(d.esperarFecho(), "rx já não consegue ligar (OLA;rx recusado)");
    }

    // nenhuma réplica tem texto em claro, a master key ou o catálogo
    static void confidencialidade() throws Exception {
        titulo("Confidencialidade das réplicas");
        byte[] mk = Files.readAllBytes(Wire.MASTER_KEY);
        byte[] claro = "registo sintético".getBytes(StandardCharsets.UTF_8);
        byte[] cat = Files.readAllBytes(Wire.CATALOGO);
        String umaLinha = new String(cat, StandardCharsets.UTF_8).split("\n")[0];
        boolean limpo = true;
        int ficheiros = 0;
        for (String r : List.of("r1", "r2", "r3", "rf", "rq")) {
            Path d = Paths.get("dados-" + r);
            if (!Files.exists(d)) continue;
            try (DirectoryStream<Path> ds = Files.newDirectoryStream(d)) {
                for (Path p : ds) {
                    ficheiros++;
                    byte[] b = Files.readAllBytes(p);
                    if (contem(b, mk) || contem(b, claro) || contem(b, umaLinha.getBytes(StandardCharsets.UTF_8))) limpo = false;
                }
            }
        }
        verifica(limpo, ficheiros + " ficheiros das réplicas sem texto em claro, sem a master.key e sem linhas do catálogo");
    }

    // ------------------------------------------------------------------ apoio

    static void arrancarLider() throws Exception {
        titulo("Arranque do líder (sem Discord) com hub em " + URL + ", chunkMaxBytes=" + Wire.CHUNK_MAX_BYTES);
        lider = Lider.arrancar(Ensaios::evento);
        LeaderBot.lider = lider;
        LeaderBot.arquivo = lider.arquivo;
    }

    static void evento(String tipo, String detalhe) {
        LeaderBot.evento(tipo, detalhe);
        eventos.add(tipo + ";" + detalhe);
    }

    static void rajada(int n) throws Exception {
        for (int k = 1; k <= n; k++) lider.arquivo.registar("ensaio", "arquivo", Verificar.sintetico(k, n));
        esperar(() -> lider.arquivo.registosPorSelar() == 0, Wire.SELAGEM_MS + 3000);
    }

    static void replica(String id, long quota, String token, String... props) throws Exception {
        List<String> cmd = new ArrayList<>();
        cmd.add(Paths.get(System.getProperty("java.home"), "bin", "java").toString());
        cmd.add("-Dstdout.encoding=UTF-8");
        cmd.addAll(List.of(props));
        cmd.addAll(List.of("-jar", jarReplica.toString(), id, URL, String.valueOf(quota)));
        if (token != null) cmd.add(token);
        File log = new File("replica-" + id + ".log");
        Process p = new ProcessBuilder(cmd).redirectErrorStream(true).redirectOutput(ProcessBuilder.Redirect.appendTo(log)).start();
        replicas.put(id, p);
    }

    static void parar(String id) throws InterruptedException {
        Process p = replicas.remove(id);
        if (p != null) {
            p.destroyForcibly();
            p.waitFor(5, TimeUnit.SECONDS);
        }
    }

    static Cliente autenticar(String id, KeyPair k) throws Exception {
        Cliente c = Cliente.ligar();
        c.enviar("OLA;" + id);
        String nonce = c.esperar("DESAFIO;").substring(8);
        c.enviar("PROVA;" + id + ";" + assinar(k, id, nonce));
        c.esperar("OK;");
        return c;
    }

    static boolean viva(String id) {
        return estado(id) == HeartbeatMonitor.Estado.VIVA;
    }

    static HeartbeatMonitor.Estado estado(String id) {
        for (ReplicaRegistry.Info i : lider.registo.instantaneo()) if (i.id.equals(id)) return i.estado;
        return null;
    }

    static List<String> ids() {
        return lider.catalogo.instantaneo().stream().map(e -> e.chunkId).toList();
    }

    static List<EntradaCatalogo> novos(List<String> antes) {
        return lider.catalogo.instantaneo().stream().filter(e -> !antes.contains(e.chunkId)).toList();
    }

    static String resumo(List<EntradaCatalogo> l) {
        return l.size() + " chunk(s) " + l.stream().map(e -> e.estado + " " + e.replicas.size() + "/" + lider.catalogo.r()).distinct().toList();
    }

    // cada réplica que o catálogo diz ter uma cópia tem mesmo o .bin e o .hdr
    static boolean consistente() {
        for (EntradaCatalogo e : lider.catalogo.instantaneo()) {
            for (String r : e.replicas) {
                Path d = Paths.get("dados-" + r);
                if (!Files.exists(d.resolve(e.chunkId + ".bin")) || !Files.exists(d.resolve(e.chunkId + ".hdr"))) return false;
            }
        }
        return true;
    }

    static List<Path> bins(String r) throws Exception {
        List<Path> l = new ArrayList<>();
        try (DirectoryStream<Path> ds = Files.newDirectoryStream(Paths.get("dados-" + r), "*.bin")) {
            for (Path p : ds) if (p.getFileName().toString().matches("[0-9a-f]{64}\\.bin")) l.add(p);   // não o manifesto.bin (E2-04)
        }
        return l;
    }

    static boolean depois(int n, String tipo, String contem) {
        for (int i = n; i < eventos.size(); i++) {
            String e = eventos.get(i);
            if (e.startsWith(tipo + ";") && e.contains(contem)) return true;
        }
        return false;
    }

    static boolean eventosCom(String tipo, String contem) {
        return depois(0, tipo, contem);
    }

    static String ultimo(String tipo) {
        for (int i = eventos.size() - 1; i >= 0; i--) {
            if (eventos.get(i).startsWith(tipo + ";")) return eventos.get(i).substring(tipo.length() + 1);
        }
        return "";
    }

    static boolean ficheiroContem(Path f, String s) {
        try {
            return Files.exists(f) && Files.readString(f).contains(s);
        } catch (Exception e) {
            return false;
        }
    }

    static boolean esperar(BooleanSupplier c, long ms) throws InterruptedException {
        long fim = System.currentTimeMillis() + ms;
        while (System.currentTimeMillis() < fim) {
            if (c.getAsBoolean()) return true;
            Thread.sleep(100);
        }
        return c.getAsBoolean();
    }

    static boolean contem(byte[] b, byte[] p) {
        outer:
        for (int i = 0; i + p.length <= b.length; i++) {
            for (int j = 0; j < p.length; j++) if (b[i + j] != p[j]) continue outer;
            return true;
        }
        return false;
    }

    static String sha256(byte[] b) throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(b));
    }

    static KeyPair par() throws Exception {
        return KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
    }

    static String pub(KeyPair k) {
        return Base64.getEncoder().encodeToString(k.getPublic().getEncoded());
    }

    static String assinar(KeyPair k, String id, String nonceB64) throws Exception {
        return Base64.getEncoder().encodeToString(ReplicacaoTeste.assinar(k, id, nonceB64));
    }

    static void titulo(String t) {
        linha("", "");
        linha("", "== " + t);
    }

    static void verifica(boolean c, String nome) {
        linha(c ? "OK   " : "FALHA", nome);
        if (c) ok++; else falhas++;
    }

    static void linha(String pre, String s) {
        String l = (pre.isEmpty() ? "" : pre + " ") + s;
        System.out.println(l);
        relatorio.add(l);
    }

    // cliente WebSocket mínimo para as tentativas maliciosas
    static final class Cliente implements WebSocket.Listener {
        private final BlockingQueue<String> recebidas = new LinkedBlockingQueue<>();
        private final StringBuilder parcial = new StringBuilder();
        private volatile boolean fechada;
        private WebSocket ws;

        static Cliente ligar() {
            Cliente c = new Cliente();
            c.ws = HttpClient.newHttpClient().newWebSocketBuilder().buildAsync(URI.create(URL), c).join();
            return c;
        }

        void enviar(String s) {
            ws.sendText(s, true).join();
        }

        String esperar(String prefixo) throws InterruptedException {
            long fim = System.currentTimeMillis() + 5000;
            while (System.currentTimeMillis() < fim) {
                String m = recebidas.poll(100, TimeUnit.MILLISECONDS);
                if (m != null && m.startsWith(prefixo)) return m;
            }
            throw new IllegalStateException("não chegou " + prefixo);
        }

        boolean esperarFecho() throws InterruptedException {
            long fim = System.currentTimeMillis() + 5000;
            while (!fechada && System.currentTimeMillis() < fim) Thread.sleep(50);
            Thread.sleep(150);            // o evento ERRO do hub é registado antes de fechar
            return fechada;
        }

        void fechar() {
            ws.sendClose(WebSocket.NORMAL_CLOSURE, "fim").join();
        }

        @Override
        public CompletionStage<?> onText(WebSocket w, CharSequence d, boolean last) {
            parcial.append(d);
            if (last) {
                recebidas.add(parcial.toString());
                parcial.setLength(0);
            }
            w.request(1);
            return null;
        }

        @Override
        public CompletionStage<?> onClose(WebSocket w, int c, String r) {
            fechada = true;
            return null;
        }

        @Override
        public void onError(WebSocket w, Throwable e) {
            fechada = true;
        }
    }
}
