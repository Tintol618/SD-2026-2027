package tpf;

import tpf.HeartbeatMonitor.Estado;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

// Estado das réplicas conhecido pelo líder: estado (VIVA/SUSPEITA/MORTA), quota e usados do último HB,
// bytes reservados para STORE ainda sem ACK e o detetor de falhas de cada uma.
//
// Sincronização: todos os métodos são synchronized no próprio registo. É chamado pelas callbacks do
// WebSocket (HB), pelo Replicador (escolha, confirmação e libertação de reservas, a partir da thread de
// replicação e das callbacks de ACK), pelo temporizador de estados e pelo /estado (thread da JDA).
final class ReplicaRegistry {
    interface Eventos {
        void evento(String tipo, String detalhe);
    }

    static final class Info {
        final String id;
        final HeartbeatMonitor monitor = new HeartbeatMonitor();
        Estado estado = Estado.MORTA;
        long quota;
        long usados;
        long reservados;

        Info(String id) {
            this.id = id;
        }

        long livre() {
            return quota - usados - reservados;
        }

        Info copia() {
            Info c = new Info(id);
            c.estado = estado;
            c.quota = quota;
            c.usados = usados;
            c.reservados = reservados;
            c.monitor.heartbeat(monitor.ultimoHb());
            return c;
        }
    }

    private final Map<String, Info> replicas = new LinkedHashMap<>();
    private final Eventos ev;

    ReplicaRegistry(Eventos ev) {
        this.ev = ev;
    }

    // uma réplica de replicas.txt (ainda sem HB neste arranque): fica MORTA até ao primeiro HB
    synchronized void conhecer(String id) {
        replicas.computeIfAbsent(id, Info::new);
    }

    // HB;<id>;<usados>;<quota>: atualiza os dados e passa a réplica a VIVA
    synchronized void onHeartbeat(String id, long usados, long quota, long agora) {
        Info i = replicas.computeIfAbsent(id, Info::new);
        i.usados = usados;
        i.quota = quota;
        i.monitor.heartbeat(agora);
        mudar(i, Estado.VIVA);
    }

    // aplicado periodicamente: SUSPEITA_MS e MORTA_MS desde o último HB
    synchronized void atualizarEstados(long agora) {
        for (Info i : replicas.values()) mudar(i, i.monitor.estado(agora));
    }

    private void mudar(Info i, Estado novo) {
        if (i.estado == novo) return;
        Estado antigo = i.estado;
        i.estado = novo;
        ev.evento("ESTADO", i.id + " " + antigo + " -> " + novo);
    }

    // Escolha e reserva na mesma secção crítica: entre a escolha e a reserva nenhum outro chunk pode ver o
    // espaço livre antigo. Candidatas: as que não estão MORTA; espaço livre = quota − usados − reservados.
    synchronized List<String> reserveAndChoose(String chunkId, long tamanho, int count, Set<String> exclude) {
        List<Placement.Candidato> cand = new ArrayList<>();
        for (Info i : replicas.values()) {
            if (i.estado != Estado.MORTA) cand.add(new Placement.Candidato(i.id, i.livre()));
        }
        List<String> escolhidas = Placement.choose(chunkId, tamanho, count, cand, exclude);
        for (String id : escolhidas) replicas.get(id).reservados += tamanho;
        return escolhidas;
    }

    // ACK válido: o espaço passa de reservado a usado (até o HB seguinte trazer o valor da própria réplica)
    synchronized void confirmarReserva(String id, long tamanho) {
        Info i = replicas.get(id);
        if (i == null) return;
        i.reservados = Math.max(0, i.reservados - tamanho);
        i.usados += tamanho;
    }

    // ACK_TIMEOUT_MS sem ACK: a reserva é devolvida
    synchronized void libertar(String id, long tamanho) {
        Info i = replicas.get(id);
        if (i == null) return;
        i.reservados = Math.max(0, i.reservados - tamanho);
    }

    // /replica-remover: deixa de existir para a colocação
    synchronized boolean remover(String id) {
        return replicas.remove(id) != null;
    }

    synchronized boolean existe(String id) {
        return replicas.containsKey(id);
    }

    // cópia coerente para mostrar (/estado) sem segurar o monitor durante a formatação
    synchronized List<Info> instantaneo() {
        List<Info> l = new ArrayList<>();
        for (Info i : replicas.values()) l.add(i.copia());
        return l;
    }
}
