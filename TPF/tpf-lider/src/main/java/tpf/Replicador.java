package tpf;

import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

// Caminho de escrita replicada (continuação do E2-02, depois de o chunk ser selado em selados/):
//   1. o chunk entra no catálogo como SELADO
//   2. reserveAndChoose(chunkId, tamanho, R, {}): menos de R escolhidas → SUBREPLICADO, envia às que há
//   3. STORE;<chunkId>;<hdrB64>;<binB64> publicado em tpf-r-<id> de cada escolhida
//   4. ACK;<id>;<chunkId>;<sha256> aceite só se: hash = chunkId, <id> = id autenticado da ligação e essa
//      réplica recebeu o STORE deste chunk → cópia acrescentada ao catálogo
//   5. DURAVEL quando os ACK válidos são ≥ W_MIN e ≥ ⌊R/2⌋+1
//   6. ACK_TIMEOUT_MS sem R cópias → liberta as reservas pendentes e nova ronda com
//      reserveAndChoose(chunkId, tamanho, R − confirmadas, tentadas), até R cópias ou MAX_RONDAS
//      (continua mesmo depois de DURAVEL)
//
// Também recebe do hub as outras mensagens das réplicas (HB e INVENTARIO).
//
// Sincronização: o Replicador é synchronized (estado das rondas). Corre na thread "replicacao" (novos
// chunks, fim de ronda, temporizador de estados) e nas callbacks do WebSocket (ACK). Segura o seu monitor
// enquanto chama o ReplicaRegistry e o Catalog (ordem fixa: Replicador → registo/catálogo), e estes nunca
// chamam o Replicador, por isso não há ciclos de espera. O hub chama-o fora do monitor do hub.
final class Replicador implements PubSubHub.Lider {
    interface Eventos {
        void evento(String tipo, String detalhe);
    }

    // uma ronda em curso de um chunk
    private static final class Pendente {
        final String chunkId;
        final long tamanho;
        final String store;                                // a mensagem STORE (igual em todas as rondas)
        final Set<String> aguardam = new LinkedHashSet<>(); // STORE enviado nesta ronda, sem ACK e com reserva
        int ronda;
        ScheduledFuture<?> fim;

        Pendente(String chunkId, long tamanho, String store) {
            this.chunkId = chunkId;
            this.tamanho = tamanho;
            this.store = store;
        }
    }

    private final Catalog cat;
    private final ReplicaRegistry reg;
    private final Eventos ev;
    private final ScheduledExecutorService agenda;
    private PubSubHub hub;

    private final Map<String, Pendente> pendentes = new HashMap<>();
    // E2-04: STORE de reparação enviados pelo Reconciler e ainda sem ACK (a reserva é libertada no ACK_TIMEOUT_MS;
    // se faltar uma cópia, a ronda seguinte do reconciliador volta a tentar)
    private final Map<String, Pendente> reparacoes = new HashMap<>();
    private volatile Reconciler reconciler;
    private volatile Recovery recovery;
    private volatile Desafios desafios;
    // chunkId → réplicas a quem foi enviado STORE (condição 3 do ACK; mantém-se depois de as rondas acabarem)
    private final Map<String, Set<String>> enviados = new HashMap<>();
    // chunkId → tamanho, para ACK que cheguem depois de a ronda acabar
    private final Map<String, Long> tamanhos = new HashMap<>();

    Replicador(Catalog cat, ReplicaRegistry reg, Eventos ev) {
        this.cat = cat;
        this.reg = reg;
        this.ev = ev;
        this.agenda = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "replicacao");
            t.setDaemon(true);
            return t;
        });
        // estados VIVA/SUSPEITA/MORTA reavaliados a cada 500 ms
        agenda.scheduleAtFixedRate(() -> reg.atualizarEstados(System.currentTimeMillis()), 500, 500, TimeUnit.MILLISECONDS);
    }

    void ligarHub(PubSubHub hub) {
        this.hub = hub;
    }

    // E2-04: destinos das mensagens novas
    void ligar(Reconciler reconciler, Recovery recovery, Desafios desafios) {
        this.reconciler = reconciler;
        this.recovery = recovery;
        this.desafios = desafios;
    }

    static String store(Sealed s) {
        Base64.Encoder b64 = Base64.getEncoder();
        return "STORE;" + s.chunkId + ";" + b64.encodeToString((s.hdr() + "\n").getBytes(StandardCharsets.UTF_8))
                + ";" + b64.encodeToString(s.cifrado);
    }

    // ------------------------------------------------------------------ reparação (E2-04)

    // chunk com colocação inicial em curso ou com STORE de reparação à espera de ACK
    synchronized boolean ocupado(String chunkId) {
        return pendentes.containsKey(chunkId) || reparacoes.containsKey(chunkId);
    }

    synchronized int reparacoesEmCurso() {
        return reparacoes.size();
    }

    // chamado pelo Reconciler com o monitor do Replicador já seguro (synchronized é reentrante): envia STORE
    // aos destinos (já reservados por reserveAndChoose); o ACK válido segue o caminho normal da E2-03
    synchronized void enviarReparacao(Sealed s, long tamanho, List<String> destinos) {
        Pendente p = reparacoes.computeIfAbsent(s.chunkId, k -> new Pendente(s.chunkId, tamanho, store(s)));
        tamanhos.put(s.chunkId, tamanho);
        Set<String> tentadas = enviados.computeIfAbsent(s.chunkId, k -> new LinkedHashSet<>());
        for (String id : destinos) {
            tentadas.add(id);
            p.aguardam.add(id);
            if (hub != null) hub.publish(Wire.topicoReplica(id), p.store);
        }
        if (p.fim != null) p.fim.cancel(false);
        p.fim = agenda.schedule(() -> fimReparacao(s.chunkId), Wire.ACK_TIMEOUT_MS, TimeUnit.MILLISECONDS);
    }

    synchronized void fimReparacao(String chunkId) {
        Pendente p = reparacoes.remove(chunkId);
        if (p == null) return;
        for (String id : p.aguardam) {
            reg.libertar(id, p.tamanho);
            ev.evento("REPARACAO-SEM-ACK", chunkId + " " + id + " (a próxima ronda do reconciliador volta a tentar)");
        }
    }

    // uma cópia deixou de existir (DELETE, POSSE_FALHOU, INTEGRIDADE): um ACK repetido dela volta a ser aceite
    // só se houver um novo STORE
    synchronized void esquecerEnvio(String chunkId, String replica) {
        Set<String> t = enviados.get(chunkId);
        if (t != null) t.remove(replica);
    }

    // recuperação total: os chunks obtidos das réplicas passam a contar como "enviados" a quem os tem, para
    // um ACK repetido dessas réplicas ser aceite
    synchronized void conhecerCopia(String chunkId, String replica, long tamanho) {
        enviados.computeIfAbsent(chunkId, k -> new LinkedHashSet<>()).add(replica);
        tamanhos.put(chunkId, tamanho);
    }

    // chamado pelo Arquivo com o seu monitor: passa logo para a thread de replicação, para a selagem
    // (e portanto o /registar) nunca esperar pela rede
    void aoSelar(Sealed s, long lsnDe, long lsnAte) {
        try {
            agenda.execute(() -> novoChunk(s, lsnDe, lsnAte));
        } catch (java.util.concurrent.RejectedExecutionException e) {
            // líder a parar: o chunk está em selados/ e entra no catálogo no próximo arranque
        }
    }

    // chunks que já estavam em selados/ mas não no catálogo (líder parou entre a selagem e o catálogo, ou
    // chunks de antes deste sprint): entram como SELADO sem cópias. A reparação é do sprint seguinte.
    void conhecerSelado(String chunkId, long lsnDe, long lsnAte, long tamanho) {
        if (cat.adicionar(new EntradaCatalogo(chunkId, lsnDe, lsnAte, tamanho))) {
            ev.evento("CATALOGO", chunkId + " lsn=" + lsnDe + ".." + lsnAte + " acrescentado como SELADO, sem cópias"
                    + " (o reconciliador coloca-o a partir de selados/)");
            Desafios d = desafios;
            if (d != null) {
                try {
                    d.gerar(chunkId, Sealed.ler(Wire.SELADOS, chunkId).cifrado);
                } catch (java.io.IOException e) {
                    ev.evento("ERRO", "desafios de " + chunkId + ": " + e.getMessage());
                }
            }
        }
    }

    synchronized void novoChunk(Sealed s, long lsnDe, long lsnAte) {
        long tamanho = s.cifrado.length;
        cat.adicionar(new EntradaCatalogo(s.chunkId, lsnDe, lsnAte, tamanho));
        Desafios d = desafios;
        if (d != null) d.gerar(s.chunkId, s.cifrado);          // E2-04: desafios de posse calculados na selagem
        Pendente p = new Pendente(s.chunkId, tamanho, store(s));
        pendentes.put(s.chunkId, p);
        tamanhos.put(s.chunkId, tamanho);
        ronda(p);
    }

    // chamado com o monitor
    private void ronda(Pendente p) {
        p.ronda++;
        int confirmadas = cat.copias(p.chunkId).size();
        int falta = cat.r() - confirmadas;
        Set<String> tentadas = enviados.computeIfAbsent(p.chunkId, k -> new LinkedHashSet<>());
        if (p.ronda > 1) ev.evento("RONDA", p.chunkId + " " + p.ronda);
        List<String> escolhidas = reg.reserveAndChoose(p.chunkId, p.tamanho, falta, tentadas);
        if (escolhidas.size() < falta) {
            ev.evento("SUBREPLICADO", p.chunkId + " " + (confirmadas + escolhidas.size()) + "/" + cat.r()
                    + " (ronda " + p.ronda + ": " + escolhidas.size() + " réplica(s) disponível(eis) para " + falta + " cópia(s) em falta)");
        }
        for (String id : escolhidas) {
            tentadas.add(id);
            p.aguardam.add(id);
            int n = hub == null ? 0 : hub.publish(Wire.topicoReplica(id), p.store);
            ev.evento("STORE", p.chunkId + " -> " + id + (n == 0 ? " (réplica sem ligação: fica à espera do ACK_TIMEOUT_MS)" : ""));
        }
        int esta = p.ronda;
        p.fim = agenda.schedule(() -> fimDeRonda(p.chunkId, esta), Wire.ACK_TIMEOUT_MS, TimeUnit.MILLISECONDS);
    }

    synchronized void fimDeRonda(String chunkId, int ronda) {
        Pendente p = pendentes.get(chunkId);
        if (p == null || p.ronda != ronda) return;
        for (String id : p.aguardam) reg.libertar(id, p.tamanho);     // sem ACK a tempo: devolve a reserva
        p.aguardam.clear();
        int confirmadas = cat.copias(chunkId).size();
        if (confirmadas >= cat.r()) {
            pendentes.remove(chunkId);
            return;
        }
        if (p.ronda >= Wire.MAX_RONDAS) {
            pendentes.remove(chunkId);
            ev.evento("SUBREPLICADO", chunkId + " " + confirmadas + "/" + cat.r() + " (confirmadas; " + Wire.MAX_RONDAS
                    + " rondas esgotadas, o resto fica para a reparação)");
            return;
        }
        ronda(p);
    }

    // ------------------------------------------------------------------ mensagens das réplicas

    @Override
    public void evento(String tipo, String detalhe) {
        ev.evento(tipo, detalhe);
    }

    // E2-04: a réplica que se acabou de autenticar recebe o manifesto mais recente
    @Override
    public void ligada(String id) {
        Reconciler r = reconciler;
        if (r != null) r.aoLigar(id);
    }

    @Override
    public void mensagem(String idLigacao, String msg) {
        String[] p = msg.split(";", -1);
        try {
            switch (p[0]) {
                // HB;<id>;<usados>;<quota>;<versaoManifesto>;<enviadoEm>   (E2-03: só os 4 primeiros campos)
                case "HB" -> {
                    if ((p.length != 4 && p.length != 6) || !p[1].equals(idLigacao)) {
                        ev.evento("ERRO", "HB inválido de " + idLigacao + ": «" + LeaderBot.resumo(msg, 60) + "»");
                        return;
                    }
                    long versao = p.length == 6 ? Long.parseLong(p[4]) : 0;
                    long enviado = p.length == 6 ? Long.parseLong(p[5]) : 0;
                    reg.onHeartbeat(idLigacao, Long.parseLong(p[2]), Long.parseLong(p[3]), versao, enviado, System.currentTimeMillis());
                }
                case "INVENTARIO" -> {
                    Wire.Inventario inv = Wire.Inventario.decode(msg);
                    Reconciler r = reconciler;
                    if (r != null) r.onInventario(idLigacao, inv);
                }
                case "ACK" -> onAck(idLigacao, p);
                case "DATA" -> {
                    Recovery r = recovery;
                    if (r != null) r.onData(idLigacao, Wire.Data.decode(msg));
                }
                case "POSSE" -> {
                    Reconciler r = reconciler;
                    if (r != null) r.onPosse(idLigacao, Wire.Posse.decode(msg));
                }
                case "MANIFESTO" -> {
                    Recovery r = recovery;
                    if (r != null) r.onManifesto(idLigacao, Wire.Manifesto.decode(msg));
                }
                default -> ev.evento("ERRO", "mensagem desconhecida de " + idLigacao + ": «" + LeaderBot.resumo(p[0], 20) + "»");
            }
        } catch (IllegalArgumentException e) {           // inclui NumberFormatException
            ev.evento("ERRO", p[0] + " inválido de " + idLigacao + ": " + e.getMessage());
        }
    }

    // ACK;<id>;<chunkId>;<sha256>
    synchronized void onAck(String idLigacao, String[] p) {
        if (p.length != 4) {
            ev.evento("ACK-REJEITADO", "? " + idLigacao + " mal-formado");
            return;
        }
        String id = p[1], chunkId = p[2], sha = p[3];
        if (!id.equals(idLigacao)) {
            ev.evento("ACK-REJEITADO", chunkId + " " + idLigacao + " id-da-mensagem=" + id + "-diferente-do-da-ligacao");
            return;
        }
        if (!sha.equals(chunkId)) {
            ev.evento("ACK-REJEITADO", chunkId + " " + id + " hash-diferente-do-chunkId");
            return;
        }
        Set<String> tentadas = enviados.get(chunkId);
        if (tentadas == null || !tentadas.contains(id)) {
            ev.evento("ACK-REJEITADO", chunkId + " " + id + " sem-STORE-deste-chunk");
            return;
        }
        Set<String> copias = cat.copias(chunkId);
        if (copias.contains(id)) return;                               // ACK repetido: já contado
        if (copias.size() >= cat.r()) {
            ev.evento("ACK-REJEITADO", chunkId + " " + id + " já-tem-R-copias");
            return;
        }
        Pendente pend = pendentes.get(chunkId);
        Pendente rep = reparacoes.get(chunkId);
        long tamanho = tamanhos.getOrDefault(chunkId, 0L);
        if (pend != null && pend.aguardam.remove(id)) reg.confirmarReserva(id, tamanho);
        else if (rep != null && rep.aguardam.remove(id)) reg.confirmarReserva(id, tamanho);
        else reg.confirmarReserva(id, 0);                              // ACK tardio: a reserva já tinha sido libertada
        boolean duravel = cat.confirmar(chunkId, id);
        int n = copias.size() + 1;
        ev.evento("ACK", chunkId + " " + id + " (" + n + "/" + cat.r() + ")" + (rep != null ? " reparação" : ""));
        if (duravel) ev.evento("DURAVEL", chunkId + " (" + n + " ACK válidos, mínimo " + Wire.acksNecessarios(cat.r()) + ")");
        if (n >= cat.r() && pend != null) {
            if (pend.fim != null) pend.fim.cancel(false);
            for (String outra : pend.aguardam) reg.libertar(outra, pend.tamanho);
            pendentes.remove(chunkId);
        }
        if (rep != null && rep.aguardam.isEmpty()) {
            if (rep.fim != null) rep.fim.cancel(false);
            reparacoes.remove(chunkId);
        }
    }

    synchronized int emCurso() {
        return pendentes.size();
    }

    void parar() {
        agenda.shutdownNow();
    }
}
