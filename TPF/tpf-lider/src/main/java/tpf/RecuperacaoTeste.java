package tpf;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;

// Testes da E2-04 que não precisam de rede: mensagens novas (encode/decode), manifesto (serialização, cifra,
// versão autenticada, escolha da versão mais alta), desafios de posse, catálogo (cópias que contam para R,
// intervalos de LSN), reconciliador (SUSPEITA não repara, MORTA sim, excesso nas réplicas com menos espaço)
// e ArquivoCheck (deteção de texto em claro). Correm com LeaderBot --teste, numa pasta temporária.
final class RecuperacaoTeste {
    private static int ok, falhas;

    private RecuperacaoTeste() { }

    static boolean correr() {
        ok = 0;
        falhas = 0;
        System.out.println("--- manutenção e recuperação (E2-04)");
        try {
            Path tmp = Files.createTempDirectory("tpf-e204-");
            mensagens();
            manifesto();
            escolha();
            desafios(tmp);
            catalogo(tmp);
            reconciliador(tmp);
            arquivoCheck(tmp);
        } catch (Exception e) {
            System.out.println("FALHA exceção inesperada: " + e);
            e.printStackTrace(System.out);
            falhas++;
        }
        System.out.println(ok + " testes de manutenção/recuperação OK, " + falhas + " falhas");
        return falhas == 0;
    }

    private static void verifica(boolean cond, String nome) {
        System.out.println((cond ? "OK   " : "FALHA ") + nome);
        if (cond) ok++; else falhas++;
    }

    private static boolean recusa(Runnable r) {
        try {
            r.run();
            return false;
        } catch (IllegalArgumentException e) {
            return true;
        }
    }

    static final String ID = "a".repeat(64);
    static final String ID2 = "b".repeat(64);

    static void mensagens() {
        verifica(Wire.Fetch.decode(new Wire.Fetch("f1", ID).encode()).equals(new Wire.Fetch("f1", ID)), "FETCH encode/decode");
        Wire.Data d = new Wire.Data("r1", "f1", ID, 1, "c2FsdA==", "bm9uY2U=", "ZGFkb3M=");
        verifica(Wire.Data.decode(d.encode()).equals(d), "DATA encode/decode");
        verifica(Wire.Delete.decode(new Wire.Delete(ID).encode()).chunkId().equals(ID), "DELETE encode/decode");
        Wire.Manifesto m = new Wire.Manifesto(7, ID, 1, "cw==", "bg==", "ZA==");
        verifica(Wire.Manifesto.decode(m.encode()).equals(m), "MANIFESTO encode/decode");
        verifica(Wire.PedidoManifesto.decode("MANIFESTO?;m3").pedido().equals("m3")
                && Wire.PedidoInventario.decode("INVENTARIO?;i4").pedido().equals("i4"), "MANIFESTO? e INVENTARIO? encode/decode");
        Wire.Inventario inv = new Wire.Inventario("r2", "0", List.of(ID, ID2));
        verifica(Wire.Inventario.decode(inv.encode()).equals(inv)
                && Wire.Inventario.decode("INVENTARIO;r2;0;0;").chunkIds().isEmpty(), "INVENTARIO encode/decode (com e sem chunks)");
        Wire.PedidoPosse q = new Wire.PedidoPosse("p1", ID, 100, 1024, "bm9uY2U=");
        verifica(Wire.PedidoPosse.decode(q.encode()).equals(q) && Wire.Posse.decode("POSSE;r1;p1;abc").hash().equals("abc"),
                "POSSE? e POSSE encode/decode");
        verifica(recusa(() -> Wire.Fetch.decode("FETCH;f1;../../x")) && recusa(() -> Wire.Inventario.decode("INVENTARIO;r1;0;3;" + ID))
                        && recusa(() -> Wire.Manifesto.decode("MANIFESTO;0;" + ID + ";1;a;b;c")) && recusa(() -> Wire.Data.decode("DATA;r1;f1")),
                "mensagens mal formadas recusadas (chunkId que não é hex, n errado, versão 0, campos em falta)");
    }

    static byte[] mk() {
        return ChunkCrypto.aleatorio(32);
    }

    static Wire.Manifesto selar(byte[] mk, byte[] claro, long versaoFora) throws Exception {
        Sealed s = ChunkCrypto.seal(mk, claro);
        Base64.Encoder b = Base64.getEncoder();
        return new Wire.Manifesto(versaoFora, s.chunkId, s.keyVersion, b.encodeToString(s.salt), b.encodeToString(s.nonce),
                b.encodeToString(s.cifrado));
    }

    static Catalog catalogoCom(Path f, int n) throws Exception {
        Files.deleteIfExists(f);
        Catalog c = Catalog.carregar(f, 3);
        for (int i = 0; i < n; i++) {
            String id = String.format("%064x", i + 1);
            c.adicionar(new EntradaCatalogo(id, i * 10L + 1, i * 10L + 10, 4112));
            c.confirmar(id, "A");
            c.confirmar(id, "B");
        }
        return c;
    }

    static void manifesto() throws Exception {
        Path tmp = Files.createTempDirectory("tpf-man-");
        Catalog c = catalogoCom(tmp.resolve("catalogo.txt"), 3);
        byte[] claro = c.paraManifesto(5);
        verifica(claro.length % Wire.PAD_BYTES == 0, "manifesto com padding até um múltiplo de PAD_BYTES");
        Catalog.ConteudoManifesto x = Catalog.deManifesto(claro);
        verifica(x.versao() == 5 && x.entradas().size() == 3 && x.entradas().get(1).replicas.equals(Set.of("A", "B"))
                && x.entradas().get(2).lsnDe == 21, "paraManifesto → deManifesto devolve o mesmo catálogo e a versão");
        byte[] mk = mk();
        Wire.Manifesto m = selar(mk, claro, 5);
        verifica(Recovery.abrirManifesto(mk, m).versao() == 5, "manifesto cifrado com ChunkCrypto abre com a master key");
        verifica(!new String(Base64.getDecoder().decode(m.dados()), StandardCharsets.ISO_8859_1).contains("TPFM"),
                "o manifesto cifrado não contém o texto do catálogo");
        boolean forjado;
        try {
            Recovery.abrirManifesto(mk(), m);
            forjado = false;
        } catch (Exception e) {
            forjado = true;
        }
        verifica(forjado, "com outra master key não abre (uma réplica não consegue forjar um manifesto)");
        Wire.Manifesto fora = new Wire.Manifesto(99, m.chunkId(), m.versaoChave(), m.salt(), m.nonce(), m.dados());
        boolean recusado;
        try {
            Recovery.abrirManifesto(mk, fora);
            recusado = false;
        } catch (Exception e) {
            recusado = e.getMessage().contains("versão exterior");
        }
        verifica(recusado, "versão à vista alterada (5 → 99) é recusada: conta a versão autenticada");
        byte[] dados = Base64.getDecoder().decode(m.dados());
        dados[10] ^= 1;
        Wire.Manifesto mexido = new Wire.Manifesto(5, m.chunkId(), 1, m.salt(), m.nonce(), Base64.getEncoder().encodeToString(dados));
        try {
            Recovery.abrirManifesto(mk, mexido);
            recusado = false;
        } catch (Exception e) {
            recusado = e.getMessage().contains("SHA-256");
        }
        verifica(recusado, "um byte alterado é apanhado pelo hash, antes de decifrar");
    }

    static void escolha() throws Exception {
        Path tmp = Files.createTempDirectory("tpf-esc-");
        byte[] mk = mk();
        Catalog c = catalogoCom(tmp.resolve("catalogo.txt"), 2);
        List<Recovery.Recebido> l = new ArrayList<>();
        l.add(new Recovery.Recebido("A", selar(mk, c.paraManifesto(1), 1)));      // antigo (Figura 4: A com v1)
        l.add(new Recovery.Recebido("B", selar(mk, c.paraManifesto(3), 3)));
        l.add(new Recovery.Recebido("X", selar(mk(), c.paraManifesto(9), 9)));    // forjado: outra chave
        l.add(new Recovery.Recebido("C", selar(mk, c.paraManifesto(2), 2)));
        Recovery.Escolha e = Recovery.escolher(l, mk, false);
        verifica(e.conteudo() != null && e.conteudo().versao() == 3 && e.de().replica().equals("B") && e.rejeitados().size() == 1,
                "escolhe a versão mais alta que autentica (v3), ignora v1/v2 e rejeita a v9 forjada");
        Recovery.Escolha f5 = Recovery.escolher(l, mk, true);
        verifica(f5.conteudo().versao() == 1, "falha 5 (aceitar o primeiro): fica com o v1 antigo");
    }

    static void desafios(Path tmp) throws Exception {
        Path f = tmp.resolve("desafios.txt");
        Desafios d = Desafios.carregar(f);
        byte[] bin = ChunkCrypto.aleatorio(8208);
        d.gerar(ID, bin);
        d.gerar(ID, bin);                                    // não duplica
        verifica(d.total() == Wire.DESAFIOS_POR_CHUNK && Files.readAllLines(f).size() == Wire.DESAFIOS_POR_CHUNK,
                "DESAFIOS_POR_CHUNK desafios pré-calculados e gravados em desafios.txt");
        Desafios.Desafio x = d.tirar(ID);
        boolean dentro = x.inicio() >= 0 && x.inicio() + x.comprimento() <= bin.length && x.comprimento() == Wire.DESAFIO_BYTES;
        String resposta = Desafios.resposta(Base64.getDecoder().decode(x.nonce()), bin, x.inicio(), x.comprimento());
        verifica(dentro && resposta.equals(x.esperado()), "a resposta de quem tem os bytes confere com a esperada");
        bin[(int) x.inicio()] ^= 1;
        verifica(!Desafios.resposta(Base64.getDecoder().decode(x.nonce()), bin, x.inicio(), x.comprimento()).equals(x.esperado()),
                "com um byte alterado no intervalo a resposta já não confere");
        verifica(Desafios.carregar(f).total() == Wire.DESAFIOS_POR_CHUNK - 1, "um desafio usado sai do ficheiro (nunca é reutilizado)");
        for (int i = 0; i < Wire.DESAFIOS_POR_CHUNK; i++) d.tirar(ID);
        verifica(d.tirar(ID) == null && d.chunksComDesafios().isEmpty(), "os desafios esgotam-se");
    }

    static ReplicaRegistry registo(List<String> eventos) {
        return new ReplicaRegistry((t, x) -> eventos.add(t + ";" + x));
    }

    static void catalogo(Path tmp) throws Exception {
        Catalog c = catalogoCom(tmp.resolve("cat2.txt"), 4);
        verifica(c.chunksEntre(15, 25).size() == 2 && c.chunksEntre(15, 25).get(0).lsnDe == 11
                && c.chunksEntre(100, 200).isEmpty(), "chunksEntre devolve os chunks que cobrem o intervalo, por ordem de LSN");
        String id = c.instantaneo().get(0).chunkId;
        verifica(c.adicionarReplica(id, "C") && !c.adicionarReplica(id, "C") && c.copias(id).size() == 3, "adicionarReplica (INVENTARIO)");
        verifica(c.removerReplica(id, "C") && c.copias(id).size() == 2, "removerReplica");
        verifica(c.removerReplicaDeTodos("A") == 4 && c.copias(id).equals(Set.of("B")), "removerReplicaDeTodos (réplica MORTA)");
        verifica(c.instantaneo().get(0).estado == EntradaCatalogo.Estado.DURAVEL, "DURAVEL não regride quando se perdem cópias");
        List<String> ev = new CopyOnWriteArrayList<>();
        ReplicaRegistry reg = registo(ev);
        long t = 1_000_000;
        reg.onHeartbeat("A", 0, 8 << 20, t);
        reg.onHeartbeat("B", 0, 8 << 20, t - 7000);          // 7 s sem HB: SUSPEITA
        reg.onHeartbeat("C", 0, 8 << 20, t - 11000);         // 11 s: MORTA
        reg.atualizarEstados(t);
        Catalog c2 = catalogoCom(tmp.resolve("cat3.txt"), 1);
        String x = c2.instantaneo().get(0).chunkId;
        c2.adicionarReplica(x, "C");
        verifica(c2.copiasNaoMortas(x, reg).equals(Set.of("A", "B")),
                "copiasNaoMortas: VIVA e SUSPEITA contam, MORTA não");
        long antes = c2.alteracoes();
        c2.setR(2);
        verifica(c2.r() == 2 && c2.alteracoes() > antes, "/config r muda R e marca o catálogo como alterado (novo manifesto)");
    }

    static void reconciliador(Path tmp) throws Exception {
        List<String> ev = new CopyOnWriteArrayList<>();
        ReplicaRegistry reg = registo(ev);
        long t = System.currentTimeMillis();
        reg.onHeartbeat("A", 0, 8 << 20, t);
        reg.onHeartbeat("B", 6 << 20, 8 << 20, t);           // B: 2 MB livres (a com menos espaço)
        reg.onHeartbeat("C", 0, 8 << 20, t);
        reg.onHeartbeat("D", 2 << 20, 8 << 20, t);
        Catalog cat = catalogoCom(tmp.resolve("cat4.txt"), 1);
        String id = cat.instantaneo().get(0).chunkId;
        cat.adicionarReplica(id, "C");
        cat.adicionarReplica(id, "D");                       // 4 cópias com R = 3
        Replicador rep = new Replicador(cat, reg, (a, b) -> ev.add(a + ";" + b));
        PubSubHub hub = new PubSubHub(0, tmp.resolve("replicas.txt"), rep);     // não arranca: publish devolve 0
        Reconciler r = new Reconciler(cat, reg, rep, Desafios.carregar(tmp.resolve("d2.txt")), hub, mk(), (a, b) -> ev.add(a + ";" + b));
        r.removerExcesso();
        verifica(ev.stream().anyMatch(e -> e.startsWith("EXCESSO;" + id + " 4/3")) && ev.stream().anyMatch(e -> e.startsWith("REMOVIDO;" + id + " B"))
                && cat.copias(id).equals(Set.of("A", "C", "D")), "excesso: DELETE na réplica com menos espaço livre (B) até restarem R");
        // B em SUSPEITA: as cópias contam, nada a reparar
        ev.clear();
        reg.onHeartbeat("B", 6 << 20, 8 << 20, t - 7000);
        reg.atualizarEstados(t);
        cat.adicionarReplica(id, "B");
        cat.removerReplica(id, "D");                         // cópias: A, C, B(SUSPEITA)
        r.estados();
        r.repararSubreplicados();
        verifica(ev.stream().noneMatch(e -> e.startsWith("SUBREPLICADO") || e.startsWith("MORTA")),
                "réplica SUSPEITA: as suas cópias contam e não há reparação");
        // B passa a MORTA: as cópias saem do catálogo e o chunk fica subreplicado
        reg.atualizarEstados(t + 20000);
        reg.onHeartbeat("A", 0, 8 << 20, t + 20000);
        reg.onHeartbeat("C", 0, 8 << 20, t + 20000);
        reg.onHeartbeat("D", 2 << 20, 8 << 20, t + 20000);
        r.estados();
        r.repararSubreplicados();
        verifica(ev.stream().anyMatch(e -> e.startsWith("MORTA;B")) && !cat.copias(id).contains("B")
                && ev.stream().anyMatch(e -> e.startsWith("SUBREPLICADO;" + id + " 2/3")),
                "réplica MORTA: cópias retiradas do catálogo e SUBREPLICADO 2/3");
        // regresso: o INVENTARIO volta a acrescentar a cópia e regista REGRESSO
        reg.onHeartbeat("B", 6 << 20, 8 << 20, t + 21000);
        r.onInventario("B", new Wire.Inventario("B", "0", List.of(id, ID2)));
        verifica(cat.copias(id).contains("B") && ev.stream().anyMatch(e -> e.startsWith("REGRESSO;B"))
                && ev.stream().anyMatch(e -> e.startsWith("REMOVIDO;" + ID2 + " B")),
                "INVENTARIO de regresso: cópia conhecida volta ao catálogo, chunk desconhecido é apagado, REGRESSO");
        r.onInventario("A", new Wire.Inventario("A", "i9", List.of()));
        verifica(!cat.copias(id).contains("A") && ev.stream().anyMatch(e -> e.startsWith("INVENTARIO-EM-FALTA;" + id + " A")),
                "INVENTARIO sem um chunk que o catálogo lhe atribuía: cópia retirada (INVENTARIO-EM-FALTA)");
        rep.parar();
        r.parar();
    }

    static void arquivoCheck(Path tmp) throws Exception {
        Path lider = Files.createDirectories(tmp.resolve("lider"));
        Path dados = Files.createDirectories(tmp.resolve("dados-r1"));
        Registo reg = new Registo(1, 1, "ana", "arquivo", "temperatura=21 humidade=40");
        Files.writeString(lider.resolve("registos.log"), reg.linha() + "\n");
        byte[] mk = mk();
        Sealed s = ChunkCrypto.seal(mk, Chunk.serializar(List.of(reg), 4096));
        s.gravar(dados);
        ArquivoCheck c = new ArquivoCheck(lider);
        c.acrescentarReplicas(dados);
        verifica(c.correr().stream().anyMatch(l -> l.contains(": 0 ocorrências em 0 ficheiros")), "ArquivoCheck: chunk cifrado não tem texto em claro");
        Files.writeString(dados.resolve("fuga.bin"), "xx temperatura=21 yy");
        ArquivoCheck c2 = new ArquivoCheck(lider);
        c2.acrescentarReplicas(dados);
        verifica(c2.correr().stream().anyMatch(l -> l.contains("texto em claro em")), "ArquivoCheck: deteta texto dos registos numa pasta de réplica");
    }
}
