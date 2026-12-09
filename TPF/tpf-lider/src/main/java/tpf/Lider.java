package tpf;

import tpf.HeartbeatMonitor.Estado;

import java.io.IOException;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

// O líder sem o Discord: arquivo local (E2-02) + hub pub/sub, registo de réplicas, catálogo e replicação
// (E2-03) + reconciliador, manifesto e recuperação (E2-04).
// Usado pelo LeaderBot (com Discord), pelo modo --consola e pelos ensaios automáticos.
final class Lider {
    interface Eventos {
        void evento(String tipo, String detalhe);
    }

    final Arquivo arquivo;
    final PubSubHub hub;
    final ReplicaRegistry registo;
    final Catalog catalogo;
    final Replicador replicador;
    final Reconciler reconciler;
    final Recovery recovery;
    final Desafios desafios;
    private final Eventos ev;

    private Lider(Arquivo arquivo, PubSubHub hub, ReplicaRegistry registo, Catalog catalogo, Replicador replicador,
                  Reconciler reconciler, Recovery recovery, Desafios desafios, Eventos ev) {
        this.arquivo = arquivo;
        this.hub = hub;
        this.registo = registo;
        this.catalogo = catalogo;
        this.replicador = replicador;
        this.reconciler = reconciler;
        this.recovery = recovery;
        this.desafios = desafios;
        this.ev = ev;
    }

    // Arranque normal:   catálogo → replicador → arquivo (trinco, master.key, registos.log, selados/) → hub
    // Recuperação total: (master.key existe, catalogo.txt não, nem registos.log nem selados/)
    //                    trinco → master.key → hub → Recovery.recuperarTudo (reescreve registos.log, selados/
    //                    e catalogo.txt) → arquivo, que retoma no LSN seguinte ao último recuperado
    static Lider arrancar(Eventos ev) throws Exception {
        Wire.validar();
        boolean total = precisaRecuperacaoTotal();
        if (!total && !Files.exists(Wire.CATALOGO) && Files.exists(Wire.REGISTOS)) {
            ev.evento("AVISO", "catalogo.txt não existe mas registos.log sim: arranque normal (o catálogo é refeito a partir de selados/)");
        }
        ReplicaRegistry reg = new ReplicaRegistry(ev::evento);
        Catalog cat = Catalog.carregar(Wire.CATALOGO, Wire.R);
        Replicador rep = new Replicador(cat, reg, ev::evento);
        Desafios des = Desafios.carregar(Wire.DESAFIOS);
        PubSubHub hub = new PubSubHub(Wire.PORTO, Wire.REPLICAS, rep);
        for (String id : hub.replicasRegistadas()) reg.conhecer(id);
        rep.ligarHub(hub);

        Arquivo a = null;
        Reconciler recon = null;
        try {
            Recovery rec;
            if (total) {
                Arquivo.trancar();
                byte[] mk = MasterKey.ler(Wire.MASTER_KEY);
                recon = new Reconciler(cat, reg, rep, des, hub, mk, ev::evento);
                rec = new Recovery(cat, reg, rep, recon, des, hub, mk, ev::evento);
                recon.ligarRecovery(rec);
                rep.ligar(recon, rec, des);
                hub.arrancar();
                ev.evento("HUB", "ws://0.0.0.0:" + Wire.PORTO + ";replicasRegistadas=" + hub.replicasRegistadas().size()
                        + ";modo=recuperação total");
                rec.recuperarTudo();
                a = Arquivo.abrir(ev::evento, rep::aoSelar);
            } else {
                a = Arquivo.abrir(ev::evento, rep::aoSelar);
                recon = new Reconciler(cat, reg, rep, des, hub, a.mk(), ev::evento);
                rec = new Recovery(cat, reg, rep, recon, des, hub, a.mk(), ev::evento);
                recon.ligarRecovery(rec);
                rep.ligar(recon, rec, des);
                for (Arquivo.ChunkSelado c : a.chunksNoArranque()) rep.conhecerSelado(c.chunkId(), c.lsnDe(), c.lsnAte(), c.tamanho());
                hub.arrancar();
                ev.evento("HUB", "ws://0.0.0.0:" + Wire.PORTO + ";replicasRegistadas=" + hub.replicasRegistadas().size()
                        + ";catalogo=" + cat.instantaneo().size() + " chunks;R=" + Wire.R + ";acksParaDuravel="
                        + Wire.acksNecessarios(Wire.R) + ";periodoHbMs=" + Wire.PERIODO_HB_MS + ";ackTimeoutMs=" + Wire.ACK_TIMEOUT_MS);
            }
            recon.iniciar();
            ev.evento("RECONCILIADOR", "ronda a cada " + Wire.RECONCILIACAO_MS + " ms;reparacoesPorRonda=" + Wire.REPARACOES_POR_RONDA
                    + ";manifestoMs=" + Wire.MANIFESTO_MS + ";versaoManifesto=" + recon.versao() + ";desafios=" + des.total()
                    + (Wire.FALHA.isEmpty() ? "" : ";FALHA=" + Wire.FALHA));
            return new Lider(a, hub, reg, cat, rep, recon, rec, des, ev);
        } catch (Exception e) {
            if (recon != null) recon.parar();
            rep.parar();
            if (a != null) a.fechar();
            try {
                hub.stop(500);
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
            }
            throw e;
        }
    }

    // o disco do líder perdeu-se: só restam master.key e replicas.txt
    static boolean precisaRecuperacaoTotal() throws IOException {
        if (!Files.exists(Wire.MASTER_KEY) || Files.exists(Wire.CATALOGO) || !Files.exists(Wire.REPLICAS)) return false;
        if (Files.exists(Wire.REGISTOS) && Files.size(Wire.REGISTOS) > 0) return false;   // nunca apagar um log local
        if (Files.isDirectory(Wire.SELADOS)) {
            try (DirectoryStream<Path> ds = Files.newDirectoryStream(Wire.SELADOS, "*.bin")) {
                if (ds.iterator().hasNext()) return false;
            }
        }
        return true;
    }

    String gerarToken() {
        return hub.gerarToken();
    }

    // /replica-remover: revoga a chave, desliga, tira da colocação e retira as suas cópias do catálogo
    // (o reconciliador repara-as noutras réplicas)
    boolean remover(String id) throws IOException {
        boolean a = hub.remover(id);
        boolean b = registo.remover(id);
        int n;
        synchronized (replicador) {
            n = catalogo.removerReplicaDeTodos(id);
        }
        if (n > 0) ev.evento("REMOVIDA", id + ": " + n + " cópias retiradas do catálogo (o reconciliador repara-as)");
        return a || b;
    }

    // /config r <n>: o reconciliador converge (repara ou remove cópias) sem mais nenhum mecanismo
    int configR(int n) {
        int antigo = catalogo.r();
        catalogo.setR(n);
        ev.evento("CONFIG", "R " + antigo + " -> " + n);
        return antigo;
    }

    Recovery.Resultado recuperar(long de, long ate) {
        return recovery.recuperar(de, ate);
    }

    // texto do /estado (Markdown do Discord; também usado na consola)
    String estado() {
        List<ReplicaRegistry.Info> rs = registo.instantaneo();
        List<EntradaCatalogo> cs = catalogo.instantaneo();
        int r = catalogo.r();
        Map<String, Integer> porReplica = new HashMap<>();
        int selado = 0, duravel = 0, menos = 0, igual = 0, mais = 0;
        for (EntradaCatalogo e : cs) {
            if (e.estado == EntradaCatalogo.Estado.DURAVEL) duravel++;
            else selado++;
            int n = 0;
            for (String id : e.replicas) {
                porReplica.merge(id, 1, Integer::sum);
                if (registo.estado(id) != Estado.MORTA) n++;
            }
            if (n < r) menos++;
            else if (n == r) igual++;
            else mais++;
        }
        StringBuilder sb = new StringBuilder();
        sb.append("**Réplicas** (R=").append(r).append(", ACK para DURAVEL=").append(Wire.acksNecessarios(r)).append(")\n");
        if (rs.isEmpty()) sb.append("_nenhuma réplica registada — usa `/replica-token`_\n");
        for (ReplicaRegistry.Info i : rs) {
            sb.append(icone(i.estado)).append(" `").append(i.id).append("` **").append(i.estado).append("** — ")
                    .append(bytes(i.usados)).append(" / ").append(bytes(i.quota));
            if (i.reservados > 0) sb.append(" (+").append(bytes(i.reservados)).append(" reservados)");
            sb.append(" — ").append(porReplica.getOrDefault(i.id, 0)).append(" chunks")
                    .append(" — manifesto v").append(i.versaoManifesto)
                    .append(hub.ligada(i.id) ? "" : " — sem ligação").append('\n');
        }
        sb.append("**Chunks**: ").append(cs.size()).append(" no catálogo — SELADO ").append(selado)
                .append(" · DURAVEL ").append(duravel).append('\n');
        sb.append("**Cópias** (em réplicas não MORTA): < R ").append(menos).append(" · = R ").append(igual)
                .append(" · > R ").append(mais).append(" — reparações em curso ").append(replicador.reparacoesEmCurso()).append('\n');
        sb.append("**Manifesto**: v").append(reconciler.versao()).append(" · desafios de posse por usar ")
                .append(desafios.total()).append('\n');
        sb.append("**Arquivo**: último LSN ").append(arquivo.ultimoLsn()).append(" · por selar ")
                .append(arquivo.registosPorSelar()).append(" · em colocação ").append(replicador.emCurso());
        return sb.toString();
    }

    private static String icone(Estado e) {
        return switch (e) {
            case VIVA -> "🟢";
            case SUSPEITA -> "🟡";
            case MORTA -> "🔴";
        };
    }

    static String bytes(long b) {
        if (b < 1024) return b + " B";
        if (b < 1024 * 1024) return String.format(Locale.ROOT, "%.1f KB", b / 1024.0);
        return String.format(Locale.ROOT, "%.1f MB", b / (1024.0 * 1024));
    }

    // paragem ordenada: sela o que está aberto, para o reconciliador, o hub e a replicação, liberta o trinco
    void fechar() {
        reconciler.parar();
        arquivo.fechar();
        try {
            hub.stop(1000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        replicador.parar();
    }
}
