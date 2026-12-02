package tpf;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.List;
import java.util.Set;

// Colocação por rendezvous hashing ponderado pelo espaço livre.
//   Cada par (chunk, réplica) tem um número pseudo-aleatório u em ]0,1[, tirado de SHA-256(chunkId|replicaId).
//   Pontuação = livre^ALFA / -ln(u). Escolhem-se as `count` réplicas com maior pontuação.
//   Não há estado nem aleatoriedade: o mesmo chunk com as mesmas réplicas e o mesmo espaço livre dá sempre a
//   mesma escolha. A probabilidade de uma réplica ser a 1.ª escolha é proporcional a livre^ALFA.
final class Placement {
    private Placement() { }

    // candidato: uma réplica não MORTA e o seu espaço livre efetivo (quota − usados − reservados)
    record Candidato(String id, long livre) { }

    static List<String> choose(String chunkId, long tamanho, int count, Collection<Candidato> vivas,
                               Set<String> exclude) {
        return choose(chunkId, tamanho, count, vivas, exclude, Wire.ALFA);
    }

    static List<String> choose(String chunkId, long tamanho, int count, Collection<Candidato> vivas,
                               Set<String> exclude, double alfa) {
        List<double[]> pont = new ArrayList<>();       // [pontuação, índice]
        List<Candidato> cand = new ArrayList<>();
        for (Candidato c : vivas) {
            if (exclude != null && exclude.contains(c.id())) continue;
            if (c.livre() < tamanho + Wire.MARGEM_BYTES) continue;     // não cabe com a margem
            cand.add(c);
            pont.add(new double[]{pontuacao(chunkId, c.id(), c.livre(), alfa), cand.size() - 1});
        }
        // pontuação decrescente; empate (improvável) desfeito pelo id, para continuar determinístico
        pont.sort(Comparator.<double[]>comparingDouble(p -> -p[0])
                .thenComparing(p -> cand.get((int) p[1]).id()));
        List<String> escolhidas = new ArrayList<>();
        for (int i = 0; i < pont.size() && escolhidas.size() < count; i++) {
            escolhidas.add(cand.get((int) pont.get(i)[1]).id());
        }
        return escolhidas;
    }

    static double pontuacao(String chunkId, String replicaId, long livre, double alfa) {
        double peso = alfa == 0 ? 1.0 : Math.pow((double) livre, alfa);
        return peso / -Math.log(u(chunkId, replicaId));
    }

    // primeiros 53 bits de SHA-256(chunkId + "|" + replicaId), v ∈ [0, 2^53), mapeados para (v + 0.5) / 2^53:
    // nunca dá 0 nem 1, por isso -ln(u) é finito e positivo
    static double u(String chunkId, String replicaId) {
        byte[] h = sha256((chunkId + "|" + replicaId).getBytes(StandardCharsets.UTF_8));
        long v = 0;
        for (int i = 0; i < 8; i++) v = (v << 8) | (h[i] & 0xff);
        v >>>= 11;                                     // 64 − 11 = 53 bits
        return (v + 0.5) / (double) (1L << 53);
    }

    private static byte[] sha256(byte[] b) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(b);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }
}
