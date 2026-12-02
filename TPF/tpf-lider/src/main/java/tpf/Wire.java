package tpf;

import java.nio.file.Path;
import java.nio.file.Paths;

// Parâmetros do arquivo. Os que vêm de Integer.getInteger/Long.getLong/getProperty podem ser alterados no
// arranque com -Dtpf.<nome>=<valor>.
final class Wire {
    private Wire() { }

    // tamanho máximo do chunk serializado (antes do padding): um registo que o faria exceder sela-o primeiro
    static final int CHUNK_MAX_BYTES = Integer.getInteger("tpf.chunkMaxBytes", 65536);
    // o chunk em claro é completado com zeros até um múltiplo deste valor
    static final int PAD_BYTES = Integer.getInteger("tpf.padBytes", 4096);
    // um chunk aberto é selado este tempo depois do seu primeiro registo, mesmo que não esteja cheio
    static final long SELAGEM_MS = Long.getLong("tpf.selagemMs", 5000);

    // cifra
    static final int MASTER_KEY_BYTES = 32;
    static final int KEY_VERSION = 1;
    static final String HKDF_INFO = "tpf-chunk-v1";
    static final String AAD_PREFIXO = "tpf-v1";
    static final int SALT_BYTES = 32;
    static final int NONCE_BYTES = 12;
    static final int TAG_BITS = 128;

    // ficheiros do líder (na pasta de onde é arrancado)
    static final Path MASTER_KEY = Paths.get(System.getProperty("tpf.masterKey", "master.key"));
    static final Path REGISTOS = Paths.get("registos.log");
    static final Path SELADOS = Paths.get("selados");
    // trinco exclusivo: só um líder de cada vez pode usar esta pasta
    static final Path TRINCO = Paths.get("lider.lock");

    // ------------------------------------------------ Sprint E2-03: hub, réplicas e escrita replicada
    // todos alteráveis com -Dtpf.<nome>=<valor> (por exemplo -Dtpf.r=5 ou -Dtpf.alfa=0)

    // porto do hub pub/sub (WebSocket) que corre no processo do líder
    static final int PORTO = Integer.getInteger("tpf.porto", 8765);
    // as réplicas enviam um HB a cada PERIODO_HB_MS; sem HB há SUSPEITA_MS passa a SUSPEITA, há MORTA_MS a MORTA
    static final long PERIODO_HB_MS = Long.getLong("tpf.periodoHbMs", 2000);
    static final long SUSPEITA_MS = Long.getLong("tpf.suspeitaMs", 6000);    // 3 heartbeats em falta
    static final long MORTA_MS = Long.getLong("tpf.mortaMs", 10000);         // 5 heartbeats em falta
    // validade de um token de /replica-token
    static final long TOKEN_VALIDADE_MS = Long.getLong("tpf.tokenValidadeMs", 600000);
    // fator de replicação e mínimo absoluto de ACK para DURAVEL
    static final int R = Integer.getInteger("tpf.r", 3);
    static final int W_MIN = Integer.getInteger("tpf.wMin", 2);
    // espera por ACK de cada ronda e número máximo de rondas de colocação por chunk
    static final long ACK_TIMEOUT_MS = Long.getLong("tpf.ackTimeoutMs", 4000);
    static final int MAX_RONDAS = Integer.getInteger("tpf.maxRondas", 3);
    // folga exigida na réplica para além do tamanho do chunk
    static final long MARGEM_BYTES = Long.getLong("tpf.margemBytes", 65536);
    // peso do espaço livre na pontuação da colocação: livre^ALFA / -ln(u)
    static final double ALFA = Double.parseDouble(System.getProperty("tpf.alfa", "1.0"));
    // religação das réplicas: 1 s, 2 s, 4 s, … até 30 s
    static final long BACKOFF_MIN_MS = Long.getLong("tpf.backoffMinMs", 1000);
    static final long BACKOFF_MAX_MS = Long.getLong("tpf.backoffMaxMs", 30000);

    // tópicos
    static final String TOPICO_LIDER = "tpf-lider";      // réplicas → líder: HB, INVENTARIO, ACK
    static final String TOPICO_CTL = "tpf-ctl";          // líder → todas (difusão, a partir do próximo sprint)
    static final String PREFIXO_REPLICA = "tpf-r-";      // líder → uma réplica: STORE

    // texto assinado pela réplica na PROVA: "tpf-registo|" + id + "|" + nonceB64
    static final String PREFIXO_PROVA = "tpf-registo|";
    static final int NONCE_DESAFIO_BYTES = 32;

    // ficheiros do líder para as réplicas
    static final Path REPLICAS = Paths.get("replicas.txt");     // id;chavePublicaB64
    static final Path CATALOGO = Paths.get("catalogo.txt");     // chunkId;lsnDe;lsnAte;tamanho;replicas;estado

    // a maioria não é uma constante: deriva de R
    static int maioria(int r) {
        return r / 2 + 1;
    }

    // ACK necessários para DURAVEL: o mínimo absoluto e a maioria de R (2 com R = 3, 3 com R = 5)
    static int acksNecessarios(int r) {
        return Math.max(W_MIN, maioria(r));
    }

    static String topicoReplica(String id) {
        return PREFIXO_REPLICA + id;
    }

    static boolean idValido(String id) {
        return id != null && id.matches("[A-Za-z0-9_-]{1,32}");
    }

    static void validar() {
        if (CHUNK_MAX_BYTES < 64) throw new IllegalArgumentException("tpf.chunkMaxBytes tem de ser >= 64");
        if (PAD_BYTES < 1) throw new IllegalArgumentException("tpf.padBytes tem de ser >= 1");
        if (SELAGEM_MS < 1) throw new IllegalArgumentException("tpf.selagemMs tem de ser >= 1");
        if (R < 1) throw new IllegalArgumentException("tpf.r tem de ser >= 1");
        if (W_MIN < 1) throw new IllegalArgumentException("tpf.wMin tem de ser >= 1");
        if (!(SUSPEITA_MS < MORTA_MS)) throw new IllegalArgumentException("tpf.suspeitaMs tem de ser < tpf.mortaMs");
        if (MAX_RONDAS < 1) throw new IllegalArgumentException("tpf.maxRondas tem de ser >= 1");
        if (ALFA < 0) throw new IllegalArgumentException("tpf.alfa tem de ser >= 0");
    }
}
