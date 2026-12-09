package tpf;

import org.java_websocket.WebSocket;
import org.java_websocket.framing.CloseFrame;
import org.java_websocket.handshake.ClientHandshake;
import org.java_websocket.server.WebSocketServer;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.KeyFactory;
import java.security.PublicKey;
import java.security.SecureRandom;
import java.security.Signature;
import java.security.spec.X509EncodedKeySpec;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

// Hub pub/sub sobre WebSocket, no mesmo processo do líder.
//
// Protocolo (texto, campos separados por ';', binários em Base64):
//   réplica → hub   OLA;<id>;<chavePublicaB64>;<token>     1.º registo
//                   OLA;<id>                               ligações seguintes
//   hub → réplica   DESAFIO;<nonceB64>                     32 bytes de SecureRandom, novos em cada ligação
//   réplica → hub   PROVA;<id>;<assinaturaB64>             Ed25519 sobre "tpf-registo|" + id + "|" + nonceB64
//   hub → réplica   OK;<id>                                autenticada
//   réplica → hub   SUB;<topico>                           só tpf-r-<o seu id> e tpf-ctl
//   réplica → hub   PUB;<topico>;<mensagem>                só tpf-lider (HB, INVENTARIO, ACK)
//   hub → réplica   <mensagem>                             o que o líder publicou num tópico subscrito (STORE)
//   hub → réplica   ERRO;<motivo>                          antes de desligar por violação do protocolo
//
// Estado por ligação: NOVA → DESAFIADA → AUTENTICADA. Qualquer mensagem fora de ordem desliga o cliente.
//
// Sincronização: as callbacks do WebSocket correm em threads da biblioteca (podem ser várias, uma por
// ligação). Os mapas partilhados (replicas, tokens, autenticadas) são protegidos pelo monitor do hub.
// As mensagens para o líder (`Lider.mensagem`) e os envios (`conn.send`) são feitos fora do monitor, para o
// hub nunca segurar o seu monitor enquanto o Replicador segura o dele.
final class PubSubHub extends WebSocketServer {
    interface Lider {
        // PUB;tpf-lider;<mensagem> de uma ligação autenticada como `idAutenticado`
        void mensagem(String idAutenticado, String mensagem);

        void evento(String tipo, String detalhe);

        default void ligada(String id) { }

        default void desligada(String id) { }
    }

    enum EstadoLigacao { NOVA, DESAFIADA, AUTENTICADA }

    // mensagens das réplicas cujo 2.º campo é o id da réplica que responde
    static final Set<String> COM_ID = Set.of("HB", "INVENTARIO", "DATA", "POSSE");

    // estado de cada ligação (anexado ao WebSocket)
    static final class Ligacao {
        EstadoLigacao estado = EstadoLigacao.NOVA;
        String id;                    // id do OLA; só é o id autenticado depois da PROVA válida
        String nonceB64;              // desafio pendente (descartado após uma tentativa)
        PublicKey chave;              // chave a usar para verificar a PROVA
        String token;                 // 1.º registo: o token apresentado (consumido só depois da PROVA)
        String chaveNovaB64;          // 1.º registo: a chave a gravar em replicas.txt
        final Set<String> subscricoes = ConcurrentHashMap.newKeySet();
    }

    private final Lider lider;
    private final Path ficheiroReplicas;
    private final SecureRandom rnd = new SecureRandom();
    private final CountDownLatch arranque = new CountDownLatch(1);
    private volatile Exception erroArranque;

    // id → chave pública (Base64 X.509), espelho de replicas.txt
    private final Map<String, String> replicas = new LinkedHashMap<>();
    // token → instante em que foi gerado; um token usado sai daqui (e passa a `tokensUsados`)
    final Map<String, Long> tokens = new HashMap<>();
    private final Set<String> tokensUsados = new HashSet<>();
    // tópico → ligações que o subscreveram
    final Map<String, Set<WebSocket>> subscricoes = new HashMap<>();
    // id autenticado → ligação atual
    private final Map<String, WebSocket> autenticadas = new HashMap<>();

    PubSubHub(int porto, Path ficheiroReplicas, Lider lider) throws IOException {
        super(new InetSocketAddress(porto));
        this.lider = lider;
        this.ficheiroReplicas = ficheiroReplicas;
        setReuseAddr(true);
        setConnectionLostTimeout(30);       // pings do WebSocket; a falha da réplica é detetada pelos HB
        carregarReplicas();
    }

    // arranca e espera que o porto fique à escuta (ou falha, por exemplo, com o porto ocupado)
    void arrancar() throws IOException, InterruptedException {
        start();
        if (!arranque.await(10, TimeUnit.SECONDS)) throw new IOException("o hub não arrancou em 10 s");
        if (erroArranque != null) throw new IOException("hub no porto " + getPort() + ": " + erroArranque.getMessage(), erroArranque);
    }

    private void carregarReplicas() throws IOException {
        if (!Files.exists(ficheiroReplicas)) return;
        for (String l : Files.readAllLines(ficheiroReplicas, StandardCharsets.UTF_8)) {
            if (l.isBlank()) continue;
            String[] p = l.trim().split(";", -1);
            if (p.length != 2 || !Wire.idValido(p[0])) throw new IOException(ficheiroReplicas + ": linha inválida");
            replicas.put(p[0], p[1]);
        }
    }

    synchronized List<String> replicasRegistadas() {
        return new ArrayList<>(replicas.keySet());
    }

    synchronized boolean ligada(String id) {
        return autenticadas.containsKey(id);
    }

    // ------------------------------------------------------------------ tokens

    // /replica-token: 24 bytes de SecureRandom em Base64 URL, uso único, válido TOKEN_VALIDADE_MS
    synchronized String gerarToken() {
        byte[] b = new byte[24];
        rnd.nextBytes(b);
        String t = Base64.getUrlEncoder().withoutPadding().encodeToString(b);
        tokens.put(t, System.currentTimeMillis());
        return t;
    }

    // null se o token pode ser usado agora; caso contrário, o motivo
    private String problemaToken(String token, long agora) {
        if (tokensUsados.contains(token)) return "token já usado";
        Long criado = tokens.get(token);
        if (criado == null) return "token desconhecido (não foi gerado por /replica-token)";
        if (agora - criado > Wire.TOKEN_VALIDADE_MS) return "token expirado (" + (agora - criado) / 1000 + " s)";
        return null;
    }

    // ------------------------------------------------------------------ WebSocket

    @Override
    public void onStart() {
        arranque.countDown();
    }

    @Override
    public void onOpen(WebSocket conn, ClientHandshake hs) {
        conn.setAttachment(new Ligacao());
    }

    @Override
    public void onClose(WebSocket conn, int code, String reason, boolean remote) {
        Ligacao l = conn.getAttachment();
        String id = null;
        synchronized (this) {
            for (Set<WebSocket> s : subscricoes.values()) s.remove(conn);
            if (l != null && l.estado == EstadoLigacao.AUTENTICADA && autenticadas.get(l.id) == conn) {
                autenticadas.remove(l.id);
                id = l.id;
            }
        }
        if (id != null) {
            lider.evento("DESLIGADA", id + " (código " + code + ")");
            lider.desligada(id);
        }
    }

    @Override
    public void onError(WebSocket conn, Exception ex) {
        if (conn == null) {                 // erro do próprio servidor (por exemplo, porto ocupado)
            erroArranque = ex;
            arranque.countDown();
            lider.evento("ERRO", "hub: " + ex.getMessage());
            return;
        }
        lider.evento("ERRO", "hub, ligação " + quem(conn) + ": " + ex.getMessage());
    }

    @Override
    public void onMessage(WebSocket conn, String msg) {
        Ligacao l = conn.getAttachment();
        if (l == null) return;
        String[] p = msg.split(";", 3);
        String tipo = p[0];
        String paraLider = null, idLider = null;
        String ligadaAgora = null;
        WebSocket antiga = null;
        synchronized (this) {
            switch (tipo) {
                case "OLA" -> { if (!ola(conn, l, msg)) return; }
                case "PROVA" -> {
                    String r = prova(conn, l, msg);
                    if (r == null) return;
                    ligadaAgora = l.id;
                    antiga = autenticadas.put(l.id, conn);
                }
                case "SUB" -> {
                    if (l.estado != EstadoLigacao.AUTENTICADA) { violacao(conn, "SUB antes de uma PROVA válida"); return; }
                    String topico = p.length > 1 ? p[1] : "";
                    if (!topico.equals(Wire.topicoReplica(l.id)) && !topico.equals(Wire.TOPICO_CTL)) {
                        violacao(conn, l.id + " tentou subscrever «" + topico + "»");
                        return;
                    }
                    subscricoes.computeIfAbsent(topico, k -> ConcurrentHashMap.newKeySet()).add(conn);
                    l.subscricoes.add(topico);
                }
                case "PUB" -> {
                    if (l.estado != EstadoLigacao.AUTENTICADA) { violacao(conn, "PUB antes de uma PROVA válida"); return; }
                    if (p.length < 3 || !p[1].equals(Wire.TOPICO_LIDER)) {
                        violacao(conn, l.id + " tentou publicar em «" + (p.length > 1 ? p[1] : "") + "»");
                        return;
                    }
                    paraLider = p[2];
                    idLider = l.id;            // o id autenticado da ligação, não o que vier na mensagem
                    // E2-04: respostas com um campo <replica> só são aceites se for o id autenticado (o ACK
                    // é verificado no Replicador, que regista ACK-REJEITADO como na E2-03)
                    String[] q = paraLider.split(";", 3);
                    if (COM_ID.contains(q[0]) && (q.length < 2 || !q[1].equals(l.id))) {
                        lider.evento("ERRO", "hub: " + q[0] + " de " + l.id + " com <replica>=«"
                                + (q.length > 1 ? LeaderBot.resumo(q[1], 32) : "") + "» descartada");
                        return;
                    }
                }
                default -> { violacao(conn, "mensagem desconhecida «" + LeaderBot.resumo(tipo, 20) + "»"); return; }
            }
        }
        if (antiga != null && antiga != conn) antiga.close(CloseFrame.NORMAL, "substituída por uma ligação nova");
        if (ligadaAgora != null) {
            conn.send("OK;" + ligadaAgora);
            lider.evento("LIGADA", ligadaAgora + " autenticada (Ed25519) de " + conn.getRemoteSocketAddress());
            lider.ligada(ligadaAgora);
        }
        if (paraLider != null) lider.mensagem(idLider, paraLider);
    }

    // chamado com o monitor do hub
    private boolean ola(WebSocket conn, Ligacao l, String msg) {
        if (l.estado != EstadoLigacao.NOVA) { violacao(conn, "segundo OLA na mesma ligação"); return false; }
        String[] p = msg.split(";", -1);
        if ((p.length != 2 && p.length != 4) || !Wire.idValido(p[1])) { violacao(conn, "OLA mal formado"); return false; }
        String id = p[1];
        String registada = replicas.get(id);
        try {
            if (p.length == 2) {
                if (registada == null) { violacao(conn, "OLA de «" + id + "», que não está registada (falta o token)"); return false; }
                l.chave = chavePublica(registada);
            } else {
                String chaveB64 = p[2], token = p[3];
                if (registada != null && !registada.equals(chaveB64)) {
                    violacao(conn, "OLA de «" + id + "» com uma chave diferente da registada");
                    return false;
                }
                if (registada == null) {
                    String prob = problemaToken(token, System.currentTimeMillis());
                    if (prob != null) { violacao(conn, "registo de «" + id + "» recusado: " + prob); return false; }
                    l.token = token;
                    l.chaveNovaB64 = chaveB64;
                }
                l.chave = chavePublica(chaveB64);
            }
        } catch (GeneralSecurityException | IllegalArgumentException e) {
            violacao(conn, "chave pública de «" + id + "» inválida: " + e.getMessage());
            return false;
        }
        byte[] nonce = new byte[Wire.NONCE_DESAFIO_BYTES];
        rnd.nextBytes(nonce);
        l.id = id;
        l.nonceB64 = Base64.getEncoder().encodeToString(nonce);
        l.estado = EstadoLigacao.DESAFIADA;
        conn.send("DESAFIO;" + l.nonceB64);
        return true;
    }

    // chamado com o monitor do hub; devolve o id autenticado ou null (ligação já fechada)
    private String prova(WebSocket conn, Ligacao l, String msg) {
        if (l.estado != EstadoLigacao.DESAFIADA) { violacao(conn, "PROVA sem DESAFIO"); return null; }
        String[] p = msg.split(";", -1);
        String nonce = l.nonceB64;
        l.nonceB64 = null;                                  // uma só tentativa por desafio
        if (p.length != 3 || !p[1].equals(l.id)) { violacao(conn, "PROVA com um id diferente do OLA"); return null; }
        boolean ok;
        try {
            ok = verificarProva(l.chave, l.id, nonce, Base64.getDecoder().decode(p[2]));
        } catch (GeneralSecurityException | IllegalArgumentException e) {
            ok = false;
        }
        if (!ok) { violacao(conn, "PROVA inválida de «" + l.id + "» (assinatura não confere)"); return null; }
        if (l.token != null) {
            // 1.º registo: só agora, com a posse da chave provada, se consome o token e se grava a réplica
            String prob = problemaToken(l.token, System.currentTimeMillis());
            if (prob != null) { violacao(conn, "registo de «" + l.id + "» recusado: " + prob); return null; }
            if (replicas.containsKey(l.id)) { violacao(conn, "«" + l.id + "» foi registada entretanto"); return null; }
            tokens.remove(l.token);
            tokensUsados.add(l.token);
            replicas.put(l.id, l.chaveNovaB64);
            try {
                gravarReplicas();
            } catch (IOException e) {
                replicas.remove(l.id);
                violacao(conn, "não foi possível gravar " + ficheiroReplicas + ": " + e.getMessage());
                return null;
            }
            lider.evento("REPLICA", l.id + " registada em " + ficheiroReplicas + " (token consumido)");
            l.token = null;
            l.chaveNovaB64 = null;
        }
        l.estado = EstadoLigacao.AUTENTICADA;
        return l.id;
    }

    // a réplica assina "tpf-registo|" + id + "|" + nonceB64 (UTF-8) com a sua chave privada Ed25519
    static boolean verificarProva(PublicKey chave, String id, String nonceB64, byte[] assinatura)
            throws GeneralSecurityException {
        Signature s = Signature.getInstance("Ed25519");
        s.initVerify(chave);
        s.update(textoProva(id, nonceB64));
        return s.verify(assinatura);
    }

    static byte[] textoProva(String id, String nonceB64) {
        return (Wire.PREFIXO_PROVA + id + "|" + nonceB64).getBytes(StandardCharsets.UTF_8);
    }

    static PublicKey chavePublica(String b64) throws GeneralSecurityException {
        return KeyFactory.getInstance("Ed25519").generatePublic(new X509EncodedKeySpec(Base64.getDecoder().decode(b64)));
    }

    // chamado com o monitor do hub: ERRO no líder, ERRO;<motivo> ao cliente e desliga
    private void violacao(WebSocket conn, String motivo) {
        lider.evento("ERRO", "hub: " + motivo + " (" + conn.getRemoteSocketAddress() + "); cliente desligado");
        Ligacao l = conn.getAttachment();
        if (l != null && l.estado == EstadoLigacao.AUTENTICADA && autenticadas.get(l.id) == conn) {
            autenticadas.remove(l.id);
        }
        for (Set<WebSocket> s : subscricoes.values()) s.remove(conn);
        conn.setAttachment(null);                           // nada mais desta ligação é aceite
        try {
            conn.send("ERRO;" + motivo.replace(';', ','));
        } catch (RuntimeException ignorado) { }
        conn.close(CloseFrame.POLICY_VALIDATION, "violação do protocolo");
    }

    private void gravarReplicas() throws IOException {
        StringBuilder sb = new StringBuilder();
        for (Map.Entry<String, String> e : replicas.entrySet()) sb.append(e.getKey()).append(';').append(e.getValue()).append('\n');
        Sealed.escreverAtomico(ficheiroReplicas, sb.toString().getBytes(StandardCharsets.UTF_8));
    }

    // ------------------------------------------------------------------ publicação

    // envia `mensagem` às ligações que subscreveram `topico`; devolve quantas
    int publish(String topico, String mensagem) {
        List<WebSocket> destino;
        synchronized (this) {
            Set<WebSocket> s = subscricoes.get(topico);
            destino = s == null ? List.of() : new ArrayList<>(s);
        }
        int n = 0;
        for (WebSocket c : destino) {
            if (c.isOpen()) {
                c.send(mensagem);
                n++;
            }
        }
        return n;
    }

    // /replica-remover: revoga a chave (sai de replicas.txt) e desliga a réplica se estiver ligada
    boolean remover(String id) throws IOException {
        WebSocket c;
        synchronized (this) {
            if (replicas.remove(id) == null) return false;
            gravarReplicas();
            c = autenticadas.remove(id);
            if (c != null) {
                for (Iterator<Set<WebSocket>> it = subscricoes.values().iterator(); it.hasNext(); ) it.next().remove(c);
                c.setAttachment(null);
            }
        }
        if (c != null) {
            try {
                c.send("ERRO;réplica removida pelo administrador");
            } catch (RuntimeException ignorado) { }
            c.close(CloseFrame.POLICY_VALIDATION, "réplica removida");
        }
        return true;
    }

    private static String quem(WebSocket conn) {
        Ligacao l = conn.getAttachment();
        return (l != null && l.id != null ? l.id + "@" : "") + conn.getRemoteSocketAddress();
    }
}
