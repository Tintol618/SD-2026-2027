package tpf;

import java.util.LinkedHashSet;
import java.util.Set;

// Uma linha de catalogo.txt:  chunkId;lsnDe;lsnAte;tamanho;replicas;estado
//   replicas: as réplicas com cópia confirmada (ACK válido), separadas por vírgulas (vazio se nenhuma)
//   estado:   SELADO (ainda não cumpre a durabilidade) ou DURAVEL (ACK válidos ≥ W_MIN e ≥ maioria de R)
// "Subreplicado" não é um estado: é ter menos de R cópias, e pode acontecer com SELADO ou com DURAVEL.
final class EntradaCatalogo {
    enum Estado { SELADO, DURAVEL }

    final String chunkId;
    final long lsnDe;
    final long lsnAte;
    final long tamanho;           // bytes do .bin (o que ocupa em cada réplica)
    final Set<String> replicas = new LinkedHashSet<>();
    Estado estado = Estado.SELADO;

    EntradaCatalogo(String chunkId, long lsnDe, long lsnAte, long tamanho) {
        this.chunkId = chunkId;
        this.lsnDe = lsnDe;
        this.lsnAte = lsnAte;
        this.tamanho = tamanho;
    }

    String linha() {
        return chunkId + ";" + lsnDe + ";" + lsnAte + ";" + tamanho + ";" + String.join(",", replicas) + ";" + estado;
    }

    static EntradaCatalogo deLinha(String l) {
        String[] p = l.split(";", -1);
        if (p.length != 6) throw new IllegalArgumentException("esperava 6 campos e tem " + p.length);
        if (!p[0].matches("[0-9a-f]{64}")) throw new IllegalArgumentException("chunkId inválido");
        EntradaCatalogo e = new EntradaCatalogo(p[0], Long.parseLong(p[1]), Long.parseLong(p[2]), Long.parseLong(p[3]));
        if (!p[4].isEmpty()) {
            for (String r : p[4].split(",")) e.replicas.add(r);
        }
        e.estado = Estado.valueOf(p[5]);
        return e;
    }

    EntradaCatalogo copia() {
        EntradaCatalogo c = new EntradaCatalogo(chunkId, lsnDe, lsnAte, tamanho);
        c.replicas.addAll(replicas);
        c.estado = estado;
        return c;
    }
}
