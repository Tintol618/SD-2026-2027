package tpf;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collection;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;

// Recuperação a partir das réplicas (E2-04).
//
//   recuperar(de, ate)   /recuperar: o líder está a funcionar. Lê um intervalo de LSN pedindo os chunks às
//                        réplicas (FETCH → DATA). Não lê selados/ nem registos.log.
//   recuperarTudo()      o disco do líder perdeu-se: um líder novo, só com master.key e replicas.txt, recolhe
//                        os manifestos (MANIFESTO?), aceita a versão mais alta que autentica, aplica os
//                        inventários (INVENTARIO?), obtém todos os chunks e reescreve registos.log,
//                        catalogo.txt e selados/.
//
// Verificação de cada cópia, por esta ordem: SHA-256(dados) = chunkId (antes de decifrar), depois
// ChunkCrypto.open (versão de chave, aad e tag GCM). Uma cópia que falhe gera INTEGRIDADE, sai do catálogo
// e é apagada na réplica (o reconciliador repara-a na ronda seguinte); sem resposta passa-se à réplica
// seguinte sem INTEGRIDADE.
//
// Sincronização: os FETCH em curso estão num ConcurrentHashMap (pedido → CompletableFuture), completado
// pela thread do hub em onData. A espera pela resposta é feita fora de qualquer monitor.
final class Recovery {
    interface Eventos {
        void evento(String tipo, String detalhe);
    }

    private final Catalog cat;
    private final ReplicaRegistry reg;
    private final Replicador rep;
    private final Reconciler recon;
    private final Desafios desafios;
    private final PubSubHub hub;
    private final byte[] mk;
    private final Eventos ev;
    private final AtomicLong seq = new AtomicLong();

    private record EmCurso(String replica, CompletableFuture<Wire.Data> resposta) { }
    private final Map<String, EmCurso> fetches = new ConcurrentHashMap<>();

    // manifestos recebidos durante a recuperação total, por ordem de chegada
    record Recebido(String replica, Wire.Manifesto m) { }
    private volatile boolean aRecolher;
    private final List<Recebido> manifestos = new CopyOnWriteArrayList<>();

    Recovery(Catalog cat, ReplicaRegistry reg, Replicador rep, Reconciler recon, Desafios desafios, PubSubHub hub,
             byte[] mk, Eventos ev) {
        this.cat = cat;
        this.reg = reg;
        this.rep = rep;
        this.recon = recon;
        this.desafios = desafios;
        this.hub = hub;
        this.mk = mk;
        this.ev = ev;
    }

    // ------------------------------------------------------------------ mensagens (thread do hub)

    void onData(String idLigacao, Wire.Data d) {
        EmCurso e = fetches.get(d.pedido());
        if (e == null || !e.replica.equals(idLigacao)) return;        // atrasada, ou de quem não recebeu o FETCH
        fetches.remove(d.pedido());
        e.resposta.complete(d);
    }

    void onManifesto(String idLigacao, Wire.Manifesto m) {
        if (aRecolher) manifestos.add(new Recebido(idLigacao, m));
    }

    // ------------------------------------------------------------------ FETCH

    // FETCH a uma réplica; null se não responder em ACK_TIMEOUT_MS (ou se não estiver ligada)
    Wire.Data fetch(String replica, String chunkId) {
        String pedido = "f" + seq.incrementAndGet();
        CompletableFuture<Wire.Data> f = new CompletableFuture<>();
        fetches.put(pedido, new EmCurso(replica, f));
        try {
            if (hub.publish(Wire.topicoReplica(replica), new Wire.Fetch(pedido, chunkId).encode()) == 0) return null;
            return f.get(Wire.ACK_TIMEOUT_MS, TimeUnit.MILLISECONDS);
        } catch (TimeoutException e) {
            return null;
        } catch (Exception e) {
            if (e instanceof InterruptedException) Thread.currentThread().interrupt();
            return null;
        } finally {
            fetches.remove(pedido);
        }
    }

    // uma cópia verificada (hash e autenticação) e os registos que contém
    record Obtido(Sealed selado, String replica, List<Registo> registos) { }

    // pedirChunk: as réplicas não MORTA que têm o chunk, da mais rápida para a mais lenta (atraso dos últimos HB)
    Obtido obter(String chunkId) {
        return obterDe(chunkId, reg.porTempoDeResposta(cat.copias(chunkId)), null);
    }

    // `integridade` (opcional) recebe uma linha por cópia rejeitada
    Obtido obterDe(String chunkId, Collection<String> replicas, List<String> integridade) {
        for (String r : replicas) {
            Wire.Data d = fetch(r, chunkId);
            if (d == null) continue;                                   // sem resposta: a seguinte, sem INTEGRIDADE
            Obtido o = verificar(chunkId, r, d, integridade);
            if (o != null) return o;
        }
        return null;
    }

    // o hash é verificado ANTES de decifrar; só depois ChunkCrypto.open (versão, aad, tag GCM)
    private Obtido verificar(String chunkId, String replica, Wire.Data d, List<String> integridade) {
        String motivo;
        try {
            Base64.Decoder b64 = Base64.getDecoder();
            byte[] dados = b64.decode(d.dados());
            if (!d.chunkId().equals(chunkId)) {
                motivo = "DATA de outro chunk";
            } else if (!ChunkCrypto.sha256Hex(dados).equals(chunkId)) {
                motivo = "SHA-256 dos dados diferente do chunkId";
            } else {
                Sealed s = new Sealed(chunkId, d.versaoChave(), b64.decode(d.salt()), b64.decode(d.nonce()), dados);
                byte[] claro = ChunkCrypto.open(mk, s);
                List<Registo> rs = Chunk.ler(claro);
                java.util.Arrays.fill(claro, (byte) 0);
                return new Obtido(s, replica, rs);
            }
        } catch (GeneralSecurityException e) {
            motivo = "autenticação falhou (" + e.getClass().getSimpleName() + ")";
        } catch (IllegalArgumentException e) {
            motivo = "conteúdo inválido (" + e.getMessage() + ")";
        }
        ev.evento("INTEGRIDADE", chunkId + ";" + replica + ";" + motivo);
        if (integridade != null) integridade.add(replica + ": " + chunkId.substring(0, 12) + "… " + motivo);
        recon.retirarCopia(chunkId, replica);
        return null;
    }

    // ------------------------------------------------------------------ recuperação parcial

    record Resultado(List<Registo> registos, Map<String, String> replicaPorChunk, List<String> integridade,
                     List<long[]> emFalta) { }

    Resultado recuperar(long de, long ate) {
        List<Registo> todos = new ArrayList<>();
        Map<String, String> usadas = new LinkedHashMap<>();
        List<String> integ = new ArrayList<>();
        for (EntradaCatalogo e : cat.chunksEntre(de, ate)) {
            Obtido o = obterDe(e.chunkId, reg.porTempoDeResposta(e.replicas), integ);
            if (o == null) {
                ev.evento("ERRO", "/recuperar: nenhuma cópia válida de " + e.chunkId + " (LSN " + e.lsnDe + ".." + e.lsnAte + ")");
                continue;
            }
            usadas.put(e.chunkId, o.replica);
            for (Registo r : o.registos) if (r.lsn() >= de && r.lsn() <= ate) todos.add(r);
        }
        todos.sort(Comparator.comparingLong(Registo::lsn));
        // LSN do intervalo que nenhum chunk do catálogo cobre (ainda não selados, ou perdidos)
        long esperado = de;
        List<long[]> buracos = new ArrayList<>();
        for (Registo r : todos) {
            if (r.lsn() > esperado) buracos.add(new long[]{esperado, r.lsn() - 1});
            esperado = r.lsn() + 1;
        }
        if (esperado <= ate) buracos.add(new long[]{esperado, ate});
        ev.evento("RECUPERAR", "lsn=" + de + ".." + ate + ";registos=" + todos.size() + ";chunks=" + usadas.size()
                + ";replicas=" + new LinkedHashSet<>(usadas.values()));
        return new Resultado(todos, usadas, integ, buracos);
    }

    // ------------------------------------------------------------------ recuperação total

    // chamada no arranque, antes de o Arquivo abrir, com o hub já à escuta. Devolve o número de registos.
    long recuperarTudo() throws IOException {
        ev.evento("RECUPERACAO", "catalogo.txt não existe: recuperação total a partir das réplicas (só master.key e replicas.txt)");
        recon.modoRecuperacao(true);
        manifestos.clear();
        aRecolher = true;

        // 1-2. MANIFESTO? em tpf-ctl, repetido durante a janela (apanha as réplicas que se ligam mais tarde)
        long fim = System.currentTimeMillis() + Wire.ESPERA_MANIFESTO_MS;
        while (System.currentTimeMillis() < fim) {
            hub.publish(Wire.TOPICO_CTL, new Wire.PedidoManifesto("m" + seq.incrementAndGet()).encode());
            dormir(Math.min(2000, Math.max(1, fim - System.currentTimeMillis())));
        }
        aRecolher = false;
        List<Recebido> recebidos = new ArrayList<>(manifestos);
        Map<String, Long> versaoPorReplica = new TreeMap<>();
        for (Recebido r : recebidos) versaoPorReplica.merge(r.replica, r.m.versao(), Math::max);
        ev.evento("MANIFESTOS", recebidos.size() + " respostas; versão por réplica " + versaoPorReplica);

        // 3. a versão mais alta que autentica com a master key (falha 5: a primeira recebida)
        Escolha esc = escolher(recebidos, mk, Wire.falha("primeiroManifesto"));
        for (String x : esc.rejeitados) ev.evento("MANIFESTO-REJEITADO", x);
        Catalog.ConteudoManifesto escolhido = esc.conteudo;
        Recebido de = esc.de;
        long maisAlta = 0;
        if (escolhido != null) {
            ev.evento("MANIFESTO-ACEITE", "v" + escolhido.versao() + " de " + de.replica + " (" + escolhido.entradas().size()
                    + " chunks)" + (Wire.falha("primeiroManifesto") ? " — FALHA 5: o primeiro recebido" : " — a versão mais alta que autentica"));
            for (Recebido r : recebidos) {
                if (r.m.versao() < escolhido.versao()) {
                    ev.evento("MANIFESTO-IGNORADO", "v" + r.m.versao() + " de " + r.replica + " (inferior a v" + escolhido.versao() + ")");
                }
            }
            maisAlta = escolhido.versao();
            cat.substituir(escolhido.entradas());
        } else {
            ev.evento("AVISO", "nenhum manifesto válido: o catálogo é reconstruído só a partir dos inventários");
            cat.substituir(List.of());
        }
        // a próxima versão publicada é superior a todas as que se viram autenticadas (as réplicas rejeitariam
        // as mais baixas); com a falha 5 pode haver versões mais altas que nem foram abertas
        for (Recebido r : recebidos) maisAlta = Math.max(maisAlta, r.m.versao());
        recon.continuarVersao(maisAlta);

        // 4. inventários: os já recebidos e os de um INVENTARIO? em tpf-ctl
        hub.publish(Wire.TOPICO_CTL, new Wire.PedidoInventario("i" + seq.incrementAndGet()).encode());
        dormir(Wire.ACK_TIMEOUT_MS);
        Map<String, Set<String>> desconhecidos = new LinkedHashMap<>();
        for (Map.Entry<String, Wire.Inventario> x : recon.inventariosGuardados().entrySet()) {
            recon.aplicarInventario(x.getKey(), x.getValue(), desconhecidos);
        }
        recon.limparGuardados();

        // 5. todos os chunks do catálogo (e os que só os inventários conhecem: selados depois do manifesto)
        TreeMap<Long, Registo> registos = new TreeMap<>();
        int obtidos = 0, semCopia = 0;
        for (EntradaCatalogo e : cat.instantaneo()) {
            Obtido o = obter(e.chunkId);
            if (o == null) {
                semCopia++;
                ev.evento("ERRO", "recuperação: nenhuma cópia válida de " + e.chunkId + " (LSN " + e.lsnDe + ".." + e.lsnAte + ")");
                continue;
            }
            guardar(o, registos);
            obtidos++;
        }
        int foraDoManifesto = 0;
        for (Map.Entry<String, Set<String>> x : desconhecidos.entrySet()) {
            Obtido o = obterDe(x.getKey(), x.getValue(), null);
            if (o == null) continue;
            List<Registo> rs = o.registos;
            EntradaCatalogo e = new EntradaCatalogo(x.getKey(), rs.get(0).lsn(), rs.get(rs.size() - 1).lsn(), o.selado.cifrado.length);
            cat.adicionar(e);
            for (String r : x.getValue()) {
                cat.adicionarReplica(x.getKey(), r);
                rep.conhecerCopia(x.getKey(), r, e.tamanho);
            }
            ev.evento("RECUPERADO-FORA-DO-MANIFESTO", x.getKey() + " LSN " + e.lsnDe + ".." + e.lsnAte + " em " + x.getValue());
            guardar(o, registos);
            foraDoManifesto++;
        }

        // 6. registos.log reescrito de forma atómica (o Arquivo, ao abrir, retoma no LSN seguinte)
        StringBuilder sb = new StringBuilder();
        long ant = 0;
        List<String> buracos = new ArrayList<>();
        for (Registo r : registos.values()) {
            if (r.lsn() != ant + 1) buracos.add((ant + 1) + ".." + (r.lsn() - 1));
            sb.append(r.linha()).append('\n');
            ant = r.lsn();
        }
        Sealed.escreverAtomico(Wire.REGISTOS, sb.toString().getBytes(StandardCharsets.UTF_8));
        cat.gravarAtomico();
        recon.modoRecuperacao(false);
        long lsnDe = registos.isEmpty() ? 0 : registos.firstKey();
        long lsnAte = registos.isEmpty() ? 0 : registos.lastKey();
        if (!buracos.isEmpty()) ev.evento("AVISO", "LSN em falta no meio do log recuperado: " + buracos);
        ev.evento("RECUPERADO", lsnDe + ";" + lsnAte + ";" + registos.size() + " (chunks " + obtidos + " do manifesto + "
                + foraDoManifesto + " fora dele; " + semCopia + " sem cópia válida)");
        return registos.size();
    }

    // o chunk recuperado volta a selados/ (fonte de reparação e último LSN selado para o Arquivo) e ganha
    // desafios de posse novos, calculados sobre os bytes já verificados
    private void guardar(Obtido o, TreeMap<Long, Registo> registos) throws IOException {
        o.selado.gravar(Wire.SELADOS);
        desafios.gerar(o.selado.chunkId, o.selado.cifrado);
        for (Registo r : o.registos) registos.put(r.lsn(), r);
    }

    // Escolha do manifesto: percorre as respostas da versão mais alta para a mais baixa e fica com a primeira
    // que autentica. Uma réplica não consegue forjar um manifesto (não tem a master key), mas pode devolver um
    // antigo, ou alterar a versão escrita à vista: por isso a escolha é o máximo entre TODAS as respostas que
    // autenticam, e a versão usada é a de dentro do texto cifrado. Com primeiro=true (falha 5) fica com o
    // primeiro recebido que autentica, seja qual for a versão.
    record Escolha(Catalog.ConteudoManifesto conteudo, Recebido de, List<String> rejeitados) { }

    static Escolha escolher(List<Recebido> recebidos, byte[] mk, boolean primeiro) {
        List<Recebido> ordem = new ArrayList<>(recebidos);
        if (!primeiro) ordem.sort(Comparator.comparingLong((Recebido r) -> -r.m.versao()));
        List<String> rej = new ArrayList<>();
        for (Recebido r : ordem) {
            try {
                return new Escolha(abrirManifesto(mk, r.m), r, rej);
            } catch (GeneralSecurityException | IllegalArgumentException e) {
                rej.add("v" + r.m.versao() + " de " + r.replica + ": " + e.getMessage());
            }
        }
        return new Escolha(null, null, rej);
    }

    // hash antes de decifrar; depois a tag GCM; por fim a versão de dentro tem de ser igual à de fora
    static Catalog.ConteudoManifesto abrirManifesto(byte[] mk, Wire.Manifesto m) throws GeneralSecurityException {
        Base64.Decoder b64 = Base64.getDecoder();
        byte[] dados = b64.decode(m.dados());
        if (!ChunkCrypto.sha256Hex(dados).equals(m.chunkId())) {
            throw new GeneralSecurityException("SHA-256 dos dados diferente do chunkId");
        }
        Sealed s = new Sealed(m.chunkId(), m.versaoChave(), b64.decode(m.salt()), b64.decode(m.nonce()), dados);
        Catalog.ConteudoManifesto c = Catalog.deManifesto(ChunkCrypto.open(mk, s));
        if (c.versao() != m.versao()) {
            throw new GeneralSecurityException("versão exterior " + m.versao() + " diferente da autenticada " + c.versao());
        }
        return c;
    }

    private static void dormir(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
