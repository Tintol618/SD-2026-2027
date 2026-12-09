package tpf;

import tpf.HeartbeatMonitor.Estado;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.security.GeneralSecurityException;
import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

// Reconciliador (E2-04): mantém as R cópias de cada chunk ao longo do tempo. ronda() corre a cada
// RECONCILIACAO_MS num ScheduledExecutorService próprio e faz, por esta ordem:
//   0. réplicas que passaram a MORTA: as suas cópias saem do catálogo (evento MORTA)
//   1. repararSubreplicados(): cópias em réplicas não MORTA < R → SUBREPLICADO, fila por n.º de cópias
//      (menos primeiro), até REPARACOES_POR_RONDA; bytes de selados/ ou de FETCH verificado; STORE; REPARACAO
//   2. removerExcesso(): > R → EXCESSO; DELETE nas réplicas com menos espaço livre até restarem R; REMOVIDO
//   3. desafiarPosse(): um POSSE? por ronda, chunk e réplica ao acaso, desafio ainda não usado
//   4. anti-entropia: um INVENTARIO? por ronda, a uma réplica viva de cada vez
//   5. publicarManifesto(): se o catálogo mudou, ou a cada MANIFESTO_MS: cifra, versão+1, MANIFESTO às vivas
// onInventario(replica, chunkIds) corre na thread do hub, em cada INVENTARIO.
//
// Sincronização: as decisões de reparação, excesso e inventário são tomadas com o monitor do Replicador
// seguro. O Replicador é quem processa os ACK (onAck é synchronized), por isso um ACK nunca altera o
// catálogo a meio de uma decisão: ou o reconciliador vê a cópia já acrescentada, ou o ACK só é processado
// depois de a decisão (e o registo da reparação em curso) estar tomada. Os chunks com colocação ou
// reparação em curso (Replicador.ocupado) são saltados. A ordem dos monitores continua a ser
// Replicador → ReplicaRegistry/Catalog/Desafios, e estes nunca chamam ninguém. O FETCH (que espera pela
// rede) é feito fora de qualquer monitor; a seguir volta-se a verificar o número de cópias.
final class Reconciler {
    interface Eventos {
        void evento(String tipo, String detalhe);
    }

    private final Catalog cat;
    private final ReplicaRegistry reg;
    private final Replicador rep;
    private final Desafios desafios;
    private final PubSubHub hub;
    private final byte[] mk;
    private final Eventos ev;
    private volatile Recovery recovery;

    private final ScheduledExecutorService agenda = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "reconciliador");
        t.setDaemon(true);
        return t;
    });
    private final SecureRandom rnd = new SecureRandom();
    private final AtomicLong seq = new AtomicLong();

    // estado só usado na thread do reconciliador (e em onInventario, sob o monitor do Replicador)
    private final Set<String> mortas = ConcurrentHashMap.newKeySet();   // réplicas já tratadas como MORTA
    private final Set<String> subreplicados = new HashSet<>();          // para registar SUBREPLICADO só ao entrar
    private final Set<String> perdidos = new HashSet<>();               // sem cópias e sem selados/: ERRO uma vez
    private long ultimaAlteracaoPublicada = -1;
    private long ultimoManifestoMs;
    private int vez;                                                    // anti-entropia em rotação
    private volatile long versao;                                       // versão do último manifesto publicado
    private volatile String ultimoManifesto;                            // a mensagem MANIFESTO mais recente

    // POSSE? enviados e ainda sem resposta
    private record PosseEmCurso(Desafios.Desafio d, String replica, long enviadoEm) { }
    private final Map<String, PosseEmCurso> posses = new ConcurrentHashMap<>();

    // recuperação total em curso: os INVENTARIO são guardados e aplicados só depois de o catálogo ser reconstruído
    private volatile boolean emRecuperacao;
    private final Map<String, Wire.Inventario> guardados = new ConcurrentHashMap<>();

    Reconciler(Catalog cat, ReplicaRegistry reg, Replicador rep, Desafios desafios, PubSubHub hub, byte[] mk, Eventos ev)
            throws IOException {
        this.cat = cat;
        this.reg = reg;
        this.rep = rep;
        this.desafios = desafios;
        this.hub = hub;
        this.mk = mk;
        this.ev = ev;
        if (Files.exists(Wire.VERSAO_MANIFESTO)) {
            versao = Long.parseLong(Files.readString(Wire.VERSAO_MANIFESTO, StandardCharsets.UTF_8).trim());
        }
    }

    void ligarRecovery(Recovery r) {
        this.recovery = r;
    }

    void iniciar() {
        agenda.scheduleWithFixedDelay(this::ronda, Wire.RECONCILIACAO_MS, Wire.RECONCILIACAO_MS, TimeUnit.MILLISECONDS);
    }

    void parar() {
        agenda.shutdownNow();
    }

    long versao() {
        return versao;
    }

    int desafiosEmCurso() {
        return posses.size();
    }

    // recuperação total: a próxima versão publicada tem de ser superior à mais alta recuperada
    void continuarVersao(long recuperada) throws IOException {
        if (recuperada > versao) {
            versao = recuperada;
            gravarVersao();
        }
    }

    // ------------------------------------------------------------------ ronda

    void ronda() {
        try {
            if (emRecuperacao) return;
            estados();
            repararSubreplicados();
            removerExcesso();
            desafiarPosse();
            antiEntropia();
            publicarManifesto(false);
        } catch (RuntimeException e) {
            ev.evento("ERRO", "reconciliador: " + e);
        }
    }

    // 0. uma réplica que passou a MORTA deixa de contar: as suas cópias saem do catálogo (voltam com o
    //    INVENTARIO, se regressar). Uma SUSPEITA continua a contar (ver Catalog.copiasNaoMortas).
    void estados() {
        for (ReplicaRegistry.Info i : reg.instantaneo()) {
            if (i.estado == Estado.MORTA && mortas.add(i.id)) {
                int n;
                synchronized (rep) {
                    n = cat.removerReplicaDeTodos(i.id);
                }
                ev.evento("MORTA", i.id + " (" + n + " cópias retiradas do catálogo)");
            }
        }
    }

    // 1. reparação dos chunks com menos de R cópias em réplicas não MORTA
    void repararSubreplicados() {
        record Falta(EntradaCatalogo e, Set<String> vivas) { }
        record PorObter(EntradaCatalogo e, List<String> destinos) { }
        List<PorObter> porObter = new ArrayList<>();
        synchronized (rep) {
            int r = cat.r();
            List<Falta> fila = new ArrayList<>();
            for (EntradaCatalogo e : cat.instantaneo()) {
                if (rep.ocupado(e.chunkId)) continue;
                Set<String> vivas = cat.copiasNaoMortas(e.chunkId, reg);
                if (vivas.size() < r) {
                    fila.add(new Falta(e, vivas));
                    if (subreplicados.add(e.chunkId)) {
                        ev.evento("SUBREPLICADO", e.chunkId + " " + vivas.size() + "/" + r + " (reconciliador)");
                    }
                } else {
                    subreplicados.remove(e.chunkId);
                }
            }
            // fila de prioridade: menos cópias primeiro; empate pelo LSN (os mais antigos primeiro)
            fila.sort(Comparator.comparingInt((Falta f) -> f.vivas.size()).thenComparingLong(f -> f.e.lsnDe));
            int feitas = 0;
            for (Falta f : fila) {
                if (feitas >= Wire.REPARACOES_POR_RONDA) break;
                EntradaCatalogo e = f.e;
                Set<String> exclude = new LinkedHashSet<>(cat.copias(e.chunkId));   // já têm o chunk
                List<String> destinos = reg.reserveAndChoose(e.chunkId, e.tamanho, r - f.vivas.size(), exclude);
                if (destinos.isEmpty()) continue;
                Sealed s = doDisco(e.chunkId);
                if (s != null) {
                    enviar(s, e.tamanho, destinos, "lider");
                } else if (f.vivas.isEmpty()) {
                    for (String d : destinos) reg.libertar(d, e.tamanho);
                    if (perdidos.add(e.chunkId)) {
                        ev.evento("ERRO", "chunk " + e.chunkId + " (LSN " + e.lsnDe + ".." + e.lsnAte
                                + ") sem cópias em réplicas não MORTA nem em selados/: não pode ser reparado agora");
                    }
                    continue;
                } else {
                    porObter.add(new PorObter(e, destinos));   // FETCH fora do monitor
                }
                feitas++;
            }
        }
        // bytes que já não estão no disco do líder: FETCH a uma réplica viva, verificados antes de reenviar
        for (PorObter p : porObter) {
            Recovery rc = recovery;
            Recovery.Obtido o = rc == null ? null : rc.obter(p.e.chunkId);
            synchronized (rep) {
                int falta = cat.r() - cat.copiasNaoMortas(p.e.chunkId, reg).size();
                if (o == null || falta <= 0 || rep.ocupado(p.e.chunkId)) {
                    for (String d : p.destinos) reg.libertar(d, p.e.tamanho);
                    if (o == null) ev.evento("ERRO", "reparação de " + p.e.chunkId + ": nenhuma réplica devolveu uma cópia válida");
                    continue;
                }
                List<String> usar = p.destinos.subList(0, Math.min(falta, p.destinos.size()));
                for (String d : p.destinos.subList(usar.size(), p.destinos.size())) reg.libertar(d, p.e.tamanho);
                enviar(o.selado(), p.e.tamanho, usar, o.replica());
            }
        }
    }

    // chamado com o monitor do Replicador
    private void enviar(Sealed s, long tamanho, List<String> destinos, String origem) {
        rep.enviarReparacao(s, tamanho, destinos);
        for (String d : destinos) ev.evento("REPARACAO", s.chunkId + ";" + origem + ";" + d);
    }

    // selados/<chunkId>: só se o hash ainda conferir (um ficheiro local estragado não é reenviado)
    private Sealed doDisco(String chunkId) {
        try {
            if (!Files.exists(Wire.SELADOS.resolve(chunkId + ".bin"))) return null;
            Sealed s = Sealed.ler(Wire.SELADOS, chunkId);
            return ChunkCrypto.sha256Hex(s.cifrado).equals(chunkId) ? s : null;
        } catch (IOException e) {
            return null;
        }
    }

    // 2. cópias em excesso: DELETE nas réplicas VIVA com menos espaço livre, até restarem R
    void removerExcesso() {
        synchronized (rep) {
            int r = cat.r();
            for (EntradaCatalogo e : cat.instantaneo()) {
                if (rep.ocupado(e.chunkId)) continue;
                Set<String> vivas = cat.copiasNaoMortas(e.chunkId, reg);
                if (vivas.size() <= r) continue;
                ev.evento("EXCESSO", e.chunkId + " " + vivas.size() + "/" + r);
                List<String> ordem = new ArrayList<>();
                for (String id : vivas) if (reg.estado(id) == Estado.VIVA) ordem.add(id);
                ordem.sort(Comparator.comparingLong(reg::livre).thenComparing(id -> id));
                for (String id : ordem.subList(0, Math.min(vivas.size() - r, ordem.size()))) {
                    apagar(e.chunkId, id, e.tamanho);
                    ev.evento("REMOVIDO", e.chunkId + " " + id + " (excesso; livre=" + Lider.bytes(reg.livre(id)) + ")");
                }
            }
        }
    }

    // chamado com o monitor do Replicador: retira a cópia do catálogo e apaga-a na réplica
    private void apagar(String chunkId, String replica, long tamanho) {
        cat.removerReplica(chunkId, replica);
        rep.esquecerEnvio(chunkId, replica);
        reg.descontar(replica, tamanho);
        hub.publish(Wire.topicoReplica(replica), new Wire.Delete(chunkId).encode());
    }

    // POSSE_FALHOU / INTEGRIDADE: a cópia deixa de contar e é apagada na réplica (senão o INVENTARIO seguinte
    // voltava a acrescentá-la); a reparação acontece na ronda seguinte
    void retirarCopia(String chunkId, String replica) {
        synchronized (rep) {
            EntradaCatalogo e = cat.entrada(chunkId);
            if (e != null && e.replicas.contains(replica)) apagar(chunkId, replica, e.tamanho);
            else hub.publish(Wire.topicoReplica(replica), new Wire.Delete(chunkId).encode());
        }
    }

    // 3. um desafio de posse por ronda
    void desafiarPosse() {
        List<String[]> opcoes = new ArrayList<>();                     // [chunkId, réplica]
        Set<String> com = desafios.chunksComDesafios();
        for (EntradaCatalogo e : cat.instantaneo()) {
            if (!com.contains(e.chunkId)) continue;
            for (String id : e.replicas) if (reg.estado(id) == Estado.VIVA) opcoes.add(new String[]{e.chunkId, id});
        }
        if (opcoes.isEmpty()) return;
        String[] o = opcoes.get(rnd.nextInt(opcoes.size()));
        Desafios.Desafio d = desafios.tirar(o[0]);
        if (d == null) return;
        String pedido = "p" + seq.incrementAndGet();
        posses.put(pedido, new PosseEmCurso(d, o[1], System.currentTimeMillis()));
        int n = hub.publish(Wire.topicoReplica(o[1]),
                new Wire.PedidoPosse(pedido, d.chunkId(), d.inicio(), d.comprimento(), d.nonce()).encode());
        ev.evento("POSSE?", d.chunkId() + " " + o[1] + " bytes " + d.inicio() + "+" + d.comprimento() + " (pedido " + pedido + ")");
        if (n == 0) {
            agenda.execute(() -> semResposta(pedido));
            return;
        }
        agenda.schedule(() -> semResposta(pedido), Wire.ACK_TIMEOUT_MS, TimeUnit.MILLISECONDS);
    }

    // Sem resposta em ACK_TIMEOUT_MS. Só conta como POSSE_FALHOU se a réplica continuou a enviar HB depois do
    // desafio (está viva mas não responde: não tem os bytes). Se também deixou de enviar HB está parada ou sem
    // rede: o resultado é inconclusivo e quem decide é o detetor de falhas (SUSPEITA não repara, MORTA sim).
    private void semResposta(String pedido) {
        PosseEmCurso p = posses.remove(pedido);
        if (p == null) return;
        if (reg.ultimoHb(p.replica) <= p.enviadoEm) {
            ev.evento("POSSE-INCONCLUSIVO", p.d.chunkId() + " " + p.replica + " sem resposta e sem HB desde o desafio");
            return;
        }
        ev.evento("POSSE_FALHOU", p.d.chunkId() + " " + p.replica + " sem resposta em " + Wire.ACK_TIMEOUT_MS + " ms");
        retirarCopia(p.d.chunkId(), p.replica);
    }

    // POSSE;<replica>;<pedido>;<hash>: na thread do hub
    void onPosse(String idLigacao, Wire.Posse r) {
        PosseEmCurso p = posses.get(r.pedido());
        if (p == null || !p.replica.equals(idLigacao)) return;          // atrasada, ou de quem não foi desafiado
        posses.remove(r.pedido());
        if (p.d.esperado().equals(r.hash())) {
            ev.evento("POSSE", p.d.chunkId() + " " + idLigacao + " ok");
        } else {
            ev.evento("POSSE_FALHOU", p.d.chunkId() + " " + idLigacao + " resposta errada");
            retirarCopia(p.d.chunkId(), idLigacao);
        }
    }

    // 4. anti-entropia: um INVENTARIO? por ronda, rodando pelas réplicas VIVA
    void antiEntropia() {
        List<String> vivas = new ArrayList<>();
        for (ReplicaRegistry.Info i : reg.instantaneo()) if (i.estado == Estado.VIVA && hub.ligada(i.id)) vivas.add(i.id);
        if (vivas.isEmpty()) return;
        String id = vivas.get(Math.floorMod(vez++, vivas.size()));
        hub.publish(Wire.topicoReplica(id), new Wire.PedidoInventario("i" + seq.incrementAndGet()).encode());
    }

    // INVENTARIO: acrescenta as cópias conhecidas que não estavam registadas, retira as que a réplica já não
    // tem e apaga os chunks que o catálogo não conhece. REGRESSO quando a réplica estava MORTA.
    void onInventario(String replica, Wire.Inventario inv) {
        if (emRecuperacao) {
            guardados.put(replica, inv);
            return;
        }
        aplicarInventario(replica, inv, null);
    }

    // `desconhecidos` != null só na recuperação total: os chunks que o catálogo não conhece não são apagados,
    // ficam para a recuperação os tentar abrir (podem ter sido selados depois do último manifesto)
    void aplicarInventario(String replica, Wire.Inventario inv, Map<String, Set<String>> desconhecidos) {
        Set<String> tem = new LinkedHashSet<>(inv.chunkIds());
        boolean regresso = mortas.remove(replica);
        int novas = 0, apagados = 0, emFalta = 0;
        synchronized (rep) {
            for (String c : tem) {
                EntradaCatalogo e = cat.entrada(c);
                if (e != null) {
                    if (cat.adicionarReplica(c, replica)) {
                        novas++;
                        rep.conhecerCopia(c, replica, e.tamanho);
                    }
                } else if (desconhecidos != null) {
                    desconhecidos.computeIfAbsent(c, k -> new LinkedHashSet<>()).add(replica);
                } else if (!rep.ocupado(c)) {
                    hub.publish(Wire.topicoReplica(replica), new Wire.Delete(c).encode());
                    ev.evento("REMOVIDO", c + " " + replica + " (desconhecido do catálogo)");
                    apagados++;
                }
            }
            for (EntradaCatalogo e : cat.instantaneo()) {
                if (e.replicas.contains(replica) && !tem.contains(e.chunkId) && !rep.ocupado(e.chunkId)) {
                    cat.removerReplica(e.chunkId, replica);
                    rep.esquecerEnvio(e.chunkId, replica);
                    ev.evento("INVENTARIO-EM-FALTA", e.chunkId + " " + replica + " (o catálogo dizia que tinha; cópia retirada)");
                    emFalta++;
                }
            }
        }
        if (regresso) ev.evento("REGRESSO", replica + " com " + tem.size() + " chunks");
        ev.evento("INVENTARIO", replica + " pedido=" + inv.pedido() + " chunks=" + tem.size() + ";novasNoCatalogo=" + novas
                + ";desconhecidosApagados=" + apagados + ";emFalta=" + emFalta);
    }

    void modoRecuperacao(boolean sim) {
        emRecuperacao = sim;
    }

    Map<String, Wire.Inventario> inventariosGuardados() {
        return new HashMap<>(guardados);
    }

    void limparGuardados() {
        guardados.clear();
    }

    // 5. manifesto: o catálogo serializado, cifrado como um chunk, com versão crescente, para todas as VIVA
    void publicarManifesto(boolean forcar) {
        long alt = cat.alteracoes();
        long agora = System.currentTimeMillis();
        if (!forcar && alt == ultimaAlteracaoPublicada && agora - ultimoManifestoMs < Wire.MANIFESTO_MS) return;
        List<String> vivas = new ArrayList<>();
        for (ReplicaRegistry.Info i : reg.instantaneo()) if (i.estado == Estado.VIVA) vivas.add(i.id);
        if (vivas.isEmpty()) return;
        try {
            long v = versao + 1;
            byte[] claro = cat.paraManifesto(v);
            Sealed s = ChunkCrypto.seal(mk, claro);
            java.util.Arrays.fill(claro, (byte) 0);
            Base64.Encoder b64 = Base64.getEncoder();
            String msg = new Wire.Manifesto(v, s.chunkId, s.keyVersion, b64.encodeToString(s.salt),
                    b64.encodeToString(s.nonce), b64.encodeToString(s.cifrado)).encode();
            versao = v;
            gravarVersao();
            ultimoManifesto = msg;
            ultimaAlteracaoPublicada = alt;
            ultimoManifestoMs = agora;
            for (String id : vivas) hub.publish(Wire.topicoReplica(id), msg);
            ev.evento("MANIFESTO", v + ";" + cat.instantaneo().size() + " chunks;" + s.cifrado.length + " bytes;para " + vivas);
        } catch (GeneralSecurityException | IOException e) {
            ev.evento("ERRO", "manifesto: " + e.getMessage());
        }
    }

    // uma réplica acabou de se autenticar: recebe o manifesto mais recente (depois de subscrever o seu tópico)
    void aoLigar(String id) {
        String m = ultimoManifesto;
        if (m == null || emRecuperacao) return;
        agenda.schedule(() -> hub.publish(Wire.topicoReplica(id), m), 500, TimeUnit.MILLISECONDS);
    }

    private void gravarVersao() throws IOException {
        Sealed.escreverAtomico(Wire.VERSAO_MANIFESTO, (versao + "\n").getBytes(StandardCharsets.UTF_8));
    }
}
