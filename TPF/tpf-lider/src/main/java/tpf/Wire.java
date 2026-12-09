package tpf;

import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;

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

    // ------------------------------------------------ Sprint E2-04: manutenção, manifesto e recuperação

    // período do reconciliador (reparação, excesso, desafios de posse, manifesto)
    static final long RECONCILIACAO_MS = Long.getLong("tpf.reconciliacao", 5000);
    // republicação periódica do manifesto mesmo sem alterações (além de sempre que o catálogo muda);
    // justificação no README (secção 8)
    static final long MANIFESTO_MS = Long.getLong("tpf.manifesto", 30000);
    // recuperação total: tempo a recolher manifestos das réplicas
    static final long ESPERA_MANIFESTO_MS = Long.getLong("tpf.esperaManifesto", 10000);
    // máximo de chunks reparados em cada ronda do reconciliador
    static final int REPARACOES_POR_RONDA = Integer.getInteger("tpf.reparacoes", 20);
    // desafios de posse pré-calculados por chunk e bytes de cada desafio
    static final int DESAFIOS_POR_CHUNK = 8;
    static final int DESAFIO_BYTES = 1024;
    static final int NONCE_POSSE_BYTES = 16;

    static final Path DESAFIOS = Paths.get("desafios.txt");          // chunkId;inicio;comprimento;nonce;esperado
    static final Path VERSAO_MANIFESTO = Paths.get("manifesto.versao");

    // falhas introduzidas de propósito (secção 12 do enunciado), só para os ensaios:
    //   semReserva          reserveAndChoose não reserva bytes (reservados fica sempre 0)
    //   idClaro             chunkId = SHA-256 do texto em claro
    //   soVivas             o reconciliador só conta cópias em réplicas VIVA
    //   primeiroManifesto   recuperarTudo aceita o primeiro manifesto recebido
    //   nonceFixo           nonce de 12 bytes a zero em todos os chunks
    // (a falha 3, ACK antes de gravar, é da réplica: -Dtpf.falha=ackAntes no tpf-replica)
    static final String FALHA = System.getProperty("tpf.falha", "");

    static boolean falha(String nome) {
        return FALHA.equals(nome);
    }

    // ------------------------------------------------ mensagens novas (E2-04), uma classe por mensagem
    // Texto com campos separados por ';' e bytes em Base64. decode lança IllegalArgumentException se a
    // mensagem estiver mal formada; nenhum campo pode conter ';'.

    static String[] campos(String msg, String tipo, int n) {
        String[] p = msg.split(";", -1);
        if (!p[0].equals(tipo)) throw new IllegalArgumentException("esperava " + tipo + " e veio " + p[0]);
        if (p.length != n) throw new IllegalArgumentException(tipo + ": " + p.length + " campos (esperava " + n + ")");
        return p;
    }

    static String vChunkId(String s) {
        if (s == null || !s.matches("[0-9a-f]{64}")) throw new IllegalArgumentException("chunkId inválido");
        return s;
    }

    static String vPedido(String s) {
        if (s == null || !s.matches("[A-Za-z0-9_-]{1,40}")) throw new IllegalArgumentException("pedido inválido");
        return s;
    }

    static String vReplica(String s) {
        if (!idValido(s)) throw new IllegalArgumentException("id de réplica inválido");
        return s;
    }

    // FETCH;<pedido>;<chunkId>                                             líder → tpf-r-<id>
    record Fetch(String pedido, String chunkId) {
        String encode() { return "FETCH;" + pedido + ";" + chunkId; }
        static Fetch decode(String m) {
            String[] p = campos(m, "FETCH", 3);
            return new Fetch(vPedido(p[1]), vChunkId(p[2]));
        }
    }

    // DATA;<replica>;<pedido>;<chunkId>;<versaoChave>;<salt>;<nonce>;<dados>  réplica → tpf-lider
    record Data(String replica, String pedido, String chunkId, int versaoChave, String salt, String nonce, String dados) {
        String encode() {
            return "DATA;" + replica + ";" + pedido + ";" + chunkId + ";" + versaoChave + ";" + salt + ";" + nonce + ";" + dados;
        }
        static Data decode(String m) {
            String[] p = campos(m, "DATA", 8);
            return new Data(vReplica(p[1]), vPedido(p[2]), vChunkId(p[3]), Integer.parseInt(p[4]), p[5], p[6], p[7]);
        }
    }

    // DELETE;<chunkId>                                                      líder → tpf-r-<id>
    record Delete(String chunkId) {
        String encode() { return "DELETE;" + chunkId; }
        static Delete decode(String m) {
            return new Delete(vChunkId(campos(m, "DELETE", 2)[1]));
        }
    }

    // MANIFESTO;<versao>;<chunkId>;<versaoChave>;<salt>;<nonce>;<dados>     líder → tpf-r-<id> | réplica → tpf-lider
    record Manifesto(long versao, String chunkId, int versaoChave, String salt, String nonce, String dados) {
        String encode() {
            return "MANIFESTO;" + versao + ";" + chunkId + ";" + versaoChave + ";" + salt + ";" + nonce + ";" + dados;
        }
        static Manifesto decode(String m) {
            String[] p = campos(m, "MANIFESTO", 7);
            long v = Long.parseLong(p[1]);
            if (v < 1) throw new IllegalArgumentException("versão de manifesto inválida");
            return new Manifesto(v, vChunkId(p[2]), Integer.parseInt(p[3]), p[4], p[5], p[6]);
        }
    }

    // MANIFESTO?;<pedido>                                                   líder → tpf-ctl
    record PedidoManifesto(String pedido) {
        String encode() { return "MANIFESTO?;" + pedido; }
        static PedidoManifesto decode(String m) {
            return new PedidoManifesto(vPedido(campos(m, "MANIFESTO?", 2)[1]));
        }
    }

    // INVENTARIO?;<pedido>                                                  líder → tpf-r-<id> | tpf-ctl
    record PedidoInventario(String pedido) {
        String encode() { return "INVENTARIO?;" + pedido; }
        static PedidoInventario decode(String m) {
            return new PedidoInventario(vPedido(campos(m, "INVENTARIO?", 2)[1]));
        }
    }

    // INVENTARIO;<replica>;<pedido>;<n>;<chunkId>,<chunkId>,...             réplica → tpf-lider
    // (o inventário espontâneo, enviado depois de cada ligação autenticada, leva o pedido "0")
    record Inventario(String replica, String pedido, List<String> chunkIds) {
        String encode() {
            return "INVENTARIO;" + replica + ";" + pedido + ";" + chunkIds.size() + ";" + String.join(",", chunkIds);
        }
        static Inventario decode(String m) {
            String[] p = campos(m, "INVENTARIO", 5);
            int n = Integer.parseInt(p[3]);
            List<String> ids = new ArrayList<>();
            if (!p[4].isEmpty()) for (String c : p[4].split(",")) ids.add(vChunkId(c));
            if (ids.size() != n) throw new IllegalArgumentException("INVENTARIO: n=" + n + " mas a lista tem " + ids.size());
            return new Inventario(vReplica(p[1]), vPedido(p[2]), ids);
        }
    }

    // POSSE?;<pedido>;<chunkId>;<inicio>;<comprimento>;<nonce>               líder → tpf-r-<id>
    record PedidoPosse(String pedido, String chunkId, long inicio, int comprimento, String nonce) {
        String encode() {
            return "POSSE?;" + pedido + ";" + chunkId + ";" + inicio + ";" + comprimento + ";" + nonce;
        }
        static PedidoPosse decode(String m) {
            String[] p = campos(m, "POSSE?", 6);
            long ini = Long.parseLong(p[3]);
            int comp = Integer.parseInt(p[4]);
            if (ini < 0 || comp < 1) throw new IllegalArgumentException("POSSE?: intervalo inválido");
            return new PedidoPosse(vPedido(p[1]), vChunkId(p[2]), ini, comp, p[5]);
        }
    }

    // POSSE;<replica>;<pedido>;<sha256(nonce || bytes)>                      réplica → tpf-lider
    record Posse(String replica, String pedido, String hash) {
        String encode() { return "POSSE;" + replica + ";" + pedido + ";" + hash; }
        static Posse decode(String m) {
            String[] p = campos(m, "POSSE", 4);
            return new Posse(vReplica(p[1]), vPedido(p[2]), p[3]);
        }
    }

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
        if (RECONCILIACAO_MS < 100) throw new IllegalArgumentException("tpf.reconciliacao tem de ser >= 100");
        if (MANIFESTO_MS < RECONCILIACAO_MS) throw new IllegalArgumentException("tpf.manifesto tem de ser >= tpf.reconciliacao");
        if (REPARACOES_POR_RONDA < 1) throw new IllegalArgumentException("tpf.reparacoes tem de ser >= 1");
        if (ESPERA_MANIFESTO_MS < 1) throw new IllegalArgumentException("tpf.esperaManifesto tem de ser >= 1");
    }
}
