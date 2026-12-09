package tpf;

// Detetor de falhas de uma réplica, por tempo desde o último heartbeat:
//   ≤ SUSPEITA_MS → VIVA;  ≤ MORTA_MS → SUSPEITA;  depois → MORTA.
// E2-04: guarda também o tempo de resposta dos últimos heartbeats (média móvel exponencial do atraso
// chegada − envio), usado pela recuperação para pedir cada chunk primeiro à réplica mais rápida.
// Não é thread-safe por si: é usado só dentro do ReplicaRegistry, que é sincronizado.
final class HeartbeatMonitor {
    enum Estado { VIVA, SUSPEITA, MORTA }

    // peso do heartbeat mais recente na média móvel
    static final double PESO_EWMA = 0.3;

    private final long suspeitaMs;
    private final long mortaMs;
    private long ultimoHb = -1;            // -1: ainda não chegou nenhum HB desde o arranque do líder
    private double atrasoMs = -1;          // -1: ainda sem medida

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

    // HB com o instante de envio da réplica: atualiza a média do atraso (negativo, por relógios desacertados,
    // conta como 0; o que interessa é a ordem entre réplicas)
    void heartbeat(long agora, long enviadoEm) {
        heartbeat(agora);
        if (enviadoEm <= 0) return;
        double a = Math.max(0, agora - enviadoEm);
        atrasoMs = atrasoMs < 0 ? a : PESO_EWMA * a + (1 - PESO_EWMA) * atrasoMs;
    }

    long ultimoHb() {
        return ultimoHb;
    }

    // atraso médio dos últimos heartbeats; sem medida conta como muito lento
    double atrasoMs() {
        return atrasoMs < 0 ? Double.MAX_VALUE : atrasoMs;
    }

    void copiarAtraso(HeartbeatMonitor de) {
        atrasoMs = de.atrasoMs;
    }

    // E2-04: réplica conhecida de replicas.txt quando o líder arranca. Até MORTA_MS + BACKOFF_MAX_MS sem nenhum
    // HB conta como SUSPEITA e não como MORTA: depois de um reinício do líder, as réplicas podem demorar até
    // BACKOFF_MAX_MS a voltar a ligar, e declará-las MORTA logo no arranque repararia todos os chunks.
    private long gracaAte = -1;

    void graca(long agora) {
        gracaAte = agora + Wire.MORTA_MS + Wire.BACKOFF_MAX_MS;
    }

    Estado estado(long agora) {
        if (ultimoHb < 0) return agora < gracaAte ? Estado.SUSPEITA : Estado.MORTA;
        long dt = agora - ultimoHb;
        if (dt <= suspeitaMs) return Estado.VIVA;
        if (dt <= mortaMs) return Estado.SUSPEITA;
        return Estado.MORTA;
    }
}
