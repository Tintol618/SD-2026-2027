package tpf;

// Parâmetros da réplica (os mesmos valores do Wire do líder), alteráveis com -Dtpf.<nome>=<valor>.
final class Wire {
    private Wire() { }

    static final long PERIODO_HB_MS = Long.getLong("tpf.periodoHbMs", 2000);
    static final long BACKOFF_MIN_MS = Long.getLong("tpf.backoffMinMs", 1000);
    static final long BACKOFF_MAX_MS = Long.getLong("tpf.backoffMaxMs", 30000);

    static final String TOPICO_LIDER = "tpf-lider";
    static final String TOPICO_CTL = "tpf-ctl";
    static final String PREFIXO_REPLICA = "tpf-r-";
    static final String PREFIXO_PROVA = "tpf-registo|";
}
