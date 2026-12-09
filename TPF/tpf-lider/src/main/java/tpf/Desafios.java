package tpf;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HexFormat;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

// Desafios de posse pré-calculados pelo líder (E2-04). Quando o líder tem os bytes de um chunk (na selagem,
// ou depois de os obter de uma réplica e os verificar), escolhe DESAFIOS_POR_CHUNK intervalos aleatórios de
// DESAFIO_BYTES, um nonce aleatório para cada um, e guarda a resposta esperada SHA-256(nonce || bytes).
// Assim pode desafiar uma réplica mais tarde sem voltar a ter os bytes, e a réplica não pode responder sem
// os ter: o nonce só é revelado no próprio desafio.
//
// desafios.txt (uma linha por desafio ainda não usado):  chunkId;inicio;comprimento;nonceB64;esperadoHex
// Um desafio usado sai do ficheiro e nunca é repetido: depois de revelado, uma réplica podia guardar só a
// resposta e apagar os bytes.
//
// Sincronização: métodos synchronized no próprio objeto; não chama nenhum outro componente.
final class Desafios {
    record Desafio(String chunkId, long inicio, int comprimento, String nonce, String esperado) {
        String linha() {
            return chunkId + ";" + inicio + ";" + comprimento + ";" + nonce + ";" + esperado;
        }

        static Desafio deLinha(String l) {
            String[] p = l.split(";", -1);
            if (p.length != 5) throw new IllegalArgumentException("esperava 5 campos");
            return new Desafio(Wire.vChunkId(p[0]), Long.parseLong(p[1]), Integer.parseInt(p[2]), p[3], p[4]);
        }
    }

    private static final SecureRandom RND = new SecureRandom();

    private final Path ficheiro;
    private final List<Desafio> livres = new ArrayList<>();

    private Desafios(Path ficheiro) {
        this.ficheiro = ficheiro;
    }

    static Desafios carregar(Path f) throws IOException {
        Desafios d = new Desafios(f);
        if (Files.exists(f)) {
            for (String l : Files.readAllLines(f, StandardCharsets.UTF_8)) {
                if (!l.isBlank()) d.livres.add(Desafio.deLinha(l.trim()));
            }
        }
        return d;
    }

    // pré-calcula os desafios de um chunk de que o líder tem os bytes (não faz nada se já os tiver)
    synchronized void gerar(String chunkId, byte[] bin) {
        for (Desafio x : livres) if (x.chunkId.equals(chunkId)) return;
        for (Desafio x : calcular(chunkId, bin, Wire.DESAFIOS_POR_CHUNK)) livres.add(x);
        gravar();
    }

    static List<Desafio> calcular(String chunkId, byte[] bin, int n) {
        List<Desafio> l = new ArrayList<>();
        int comp = Math.min(Wire.DESAFIO_BYTES, bin.length);
        for (int i = 0; i < n; i++) {
            long inicio = bin.length == comp ? 0 : RND.nextInt(bin.length - comp + 1);
            byte[] nonce = new byte[Wire.NONCE_POSSE_BYTES];
            RND.nextBytes(nonce);
            String nonceB64 = Base64.getEncoder().encodeToString(nonce);
            l.add(new Desafio(chunkId, inicio, comp, nonceB64, resposta(nonce, bin, inicio, comp)));
        }
        return l;
    }

    // SHA-256(nonce || bin[inicio .. inicio+comprimento[); o mesmo cálculo que a réplica faz
    static String resposta(byte[] nonce, byte[] bin, long inicio, int comprimento) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            md.update(nonce);
            int ini = (int) Math.min(inicio, bin.length);
            int fim = (int) Math.min(inicio + comprimento, bin.length);
            md.update(bin, ini, fim - ini);
            return HexFormat.of().formatHex(md.digest());
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    // tira (e gasta) um desafio ainda não usado deste chunk; null se já não houver
    synchronized Desafio tirar(String chunkId) {
        for (Iterator<Desafio> it = livres.iterator(); it.hasNext(); ) {
            Desafio x = it.next();
            if (x.chunkId.equals(chunkId)) {
                it.remove();
                gravar();
                return x;
            }
        }
        return null;
    }

    synchronized Set<String> chunksComDesafios() {
        Set<String> s = new LinkedHashSet<>();
        for (Desafio x : livres) s.add(x.chunkId);
        return s;
    }

    synchronized int total() {
        return livres.size();
    }

    // chamado com o monitor
    private void gravar() {
        StringBuilder sb = new StringBuilder();
        for (Desafio x : livres) sb.append(x.linha()).append('\n');
        try {
            Sealed.escreverAtomico(ficheiro, sb.toString().getBytes(StandardCharsets.UTF_8));
        } catch (IOException e) {
            throw new UncheckedIOException("não foi possível gravar " + ficheiro, e);
        }
    }
}
