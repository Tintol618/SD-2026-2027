package tpf;

// Detetor de falhas de uma réplica, por tempo desde o último heartbeat:
//   ≤ SUSPEITA_MS → VIVA;  ≤ MORTA_MS → SUSPEITA;  depois → MORTA.
// Não é thread-safe por si: é usado só dentro do ReplicaRegistry, que é sincronizado.
final class HeartbeatMonitor {
    enum Estado { VIVA, SUSPEITA, MORTA }

    private final long suspeitaMs;
    private final long mortaMs;
    private long ultimoHb = -1;            // -1: ainda não chegou nenhum HB desde o arranque do líder

    HeartbeatMonitor() {
        this(Wire.SUSPEITA_MS, Wire.MORTA_MS);
    }

    HeartbeatMonitor(long suspeitaMs, long mortaMs) {
        this.suspeitaMs = suspeitaMs;
        this.mortaMs = mortaMs;
    }

    void heartbeat(long agora) {
        ultimoHb = agora;
    }

    long ultimoHb() {
        return ultimoHb;
    }

    Estado estado(long agora) {
        if (ultimoHb < 0) return Estado.MORTA;
        long dt = agora - ultimoHb;
        if (dt <= suspeitaMs) return Estado.VIVA;
        if (dt <= mortaMs) return Estado.SUSPEITA;
        return Estado.MORTA;
    }
}
