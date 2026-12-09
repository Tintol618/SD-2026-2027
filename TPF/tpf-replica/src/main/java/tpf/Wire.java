package tpf;

import java.util.ArrayList;
import java.util.List;

// Parâmetros da réplica (os mesmos valores do Wire do líder), alteráveis com -Dtpf.<nome>=<valor>, e as
// mensagens novas da E2-04 (cópia exata das do Wire do líder: os dois projetos não partilham código).
final class Wire {
    private Wire() { }

    static final long PERIODO_HB_MS = Long.getLong("tpf.periodoHbMs", 2000);
    static final long BACKOFF_MIN_MS = Long.getLong("tpf.backoffMinMs", 1000);
    static final long BACKOFF_MAX_MS = Long.getLong("tpf.backoffMaxMs", 30000);

    static final String TOPICO_LIDER = "tpf-lider";
    static final String TOPICO_CTL = "tpf-ctl";
    static final String PREFIXO_REPLICA = "tpf-r-";
    static final String PREFIXO_PROVA = "tpf-registo|";

    static boolean idValido(String id) {
        return id != null && id.matches("[A-Za-z0-9_-]{1,32}");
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
}
