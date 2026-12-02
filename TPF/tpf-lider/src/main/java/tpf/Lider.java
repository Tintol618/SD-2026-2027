package tpf;

import tpf.HeartbeatMonitor.Estado;

import java.io.IOException;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

// O líder sem o Discord: arquivo local (E2-02) + hub pub/sub, registo de réplicas, catálogo e replicação (E2-03).
// Usado pelo LeaderBot (com Discord), pelo modo --consola e pelos ensaios automáticos (Ensaios).
final class Lider {
    interface Eventos {
        void evento(String tipo, String detalhe);
    }

    final Arquivo arquivo;
    final PubSubHub hub;
    final ReplicaRegistry registo;
    final Catalog catalogo;
    final Replicador replicador;

    private Lider(Arquivo arquivo, PubSubHub hub, ReplicaRegistry registo, Catalog catalogo, Replicador replicador) {
        this.arquivo = arquivo;
        this.hub = hub;
        this.registo = registo;
        this.catalogo = catalogo;
        this.replicador = replicador;
    }

    // ordem: catálogo → replicador → arquivo (trinco, master.key, registos.log, selados/) → hub à escuta
    static Lider arrancar(Eventos ev) throws Exception {
        Wire.validar();
        ReplicaRegistry reg = new ReplicaRegistry(ev::evento);
        Catalog cat = Catalog.carregar(Wire.CATALOGO, Wire.R);
        Replicador rep = new Replicador(cat, reg, ev::evento);
        Arquivo a;
        try {
            a = Arquivo.abrir(ev::evento, rep::aoSelar);
        } catch (Exception e) {
            rep.parar();
            throw e;
        }
        try {
            for (Arquivo.ChunkSelado c : a.chunksNoArranque()) rep.conhecerSelado(c.chunkId(), c.lsnDe(), c.lsnAte(), c.tamanho());
            PubSubHub hub = new PubSubHub(Wire.PORTO, Wire.REPLICAS, rep);
            for (String id : hub.replicasRegistadas()) reg.conhecer(id);
            rep.ligarHub(hub);
            hub.arrancar();
            ev.evento("HUB", "ws://0.0.0.0:" + Wire.PORTO + ";replicasRegistadas=" + hub.replicasRegistadas().size()
                    + ";catalogo=" + cat.instantaneo().size() + " chunks;R=" + Wire.R + ";acksParaDuravel="
                    + Wire.acksNecessarios(Wire.R) + ";periodoHbMs=" + Wire.PERIODO_HB_MS + ";ackTimeoutMs=" + Wire.ACK_TIMEOUT_MS);
            return new Lider(a, hub, reg, cat, rep);
        } catch (Exception e) {
            rep.parar();
            a.fechar();
            throw e;
        }
    }

    String gerarToken() {
        return hub.gerarToken();
    }

    // /replica-remover: revoga a chave, desliga e tira da colocação; as cópias são tratadas no próximo sprint
    boolean remover(String id) throws IOException {
        boolean a = hub.remover(id);
        boolean b = registo.remover(id);
        return a || b;
    }

    // texto do /estado (Markdown do Discord; também usado na consola)
    String estado() {
        List<ReplicaRegistry.Info> rs = registo.instantaneo();
        List<EntradaCatalogo> cs = catalogo.instantaneo();
        int r = catalogo.r();
        Map<String, Integer> porReplica = new HashMap<>();
        int selado = 0, duravel = 0, sub = 0;
        for (EntradaCatalogo e : cs) {
            if (e.estado == EntradaCatalogo.Estado.DURAVEL) duravel++;
            else selado++;
            if (e.replicas.size() < r) sub++;
            for (String id : e.replicas) porReplica.merge(id, 1, Integer::sum);
        }
        StringBuilder sb = new StringBuilder();
        sb.append("**Réplicas** (R=").append(r).append(", ACK para DURAVEL=").append(Wire.acksNecessarios(r)).append(")\n");
        if (rs.isEmpty()) sb.append("_nenhuma réplica registada — usa `/replica-token`_\n");
        for (ReplicaRegistry.Info i : rs) {
            sb.append(icone(i.estado)).append(" `").append(i.id).append("` **").append(i.estado).append("** — ")
                    .append(bytes(i.usados)).append(" / ").append(bytes(i.quota));
            if (i.reservados > 0) sb.append(" (+").append(bytes(i.reservados)).append(" reservados)");
            sb.append(" — ").append(porReplica.getOrDefault(i.id, 0)).append(" chunks")
                    .append(hub.ligada(i.id) ? "" : " — sem ligação").append('\n');
        }
        sb.append("**Chunks**: ").append(cs.size()).append(" no catálogo — SELADO ").append(selado)
                .append(" · DURAVEL ").append(duravel).append(" · subreplicados ").append(sub).append('\n');
        sb.append("**Arquivo**: último LSN ").append(arquivo.ultimoLsn()).append(" · por selar ")
                .append(arquivo.registosPorSelar()).append(" · em replicação ").append(replicador.emCurso());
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

    // paragem ordenada: sela o que está aberto, para o hub e a replicação, liberta o trinco
    void fechar() {
        arquivo.fechar();
        try {
            hub.stop(1000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        replicador.parar();
    }
}
