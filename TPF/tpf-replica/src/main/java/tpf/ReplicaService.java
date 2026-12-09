package tpf;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.AclEntry;
import java.nio.file.attribute.AclEntryPermission;
import java.nio.file.attribute.AclEntryType;
import java.nio.file.attribute.AclFileAttributeView;
import java.nio.file.attribute.PosixFileAttributeView;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.GeneralSecurityException;
import java.security.KeyFactory;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.MessageDigest;
import java.security.PrivateKey;
import java.security.PublicKey;
import java.security.Signature;
import java.security.spec.PKCS8EncodedKeySpec;
import java.security.spec.X509EncodedKeySpec;
import java.util.ArrayList;
import java.util.Base64;
import java.util.EnumSet;
import java.util.HexFormat;
import java.util.List;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

// Réplica voluntária: guarda chunks cifrados enviados pelo líder. Nunca recebe a master key, o catálogo
// nem registos em claro: só os bytes do .bin (texto cifrado + tag) e o .hdr (keyVersion;salt;nonce).
//
// Uso: ReplicaService <id> <url> <quotaBytes> [token]
//   ex.: ReplicaService r1 ws://localhost:8765 8388608 <token de /replica-token>   (1.º registo)
//        ReplicaService r1 ws://localhost:8765 8388608                              (seguintes)
//
// Pasta dados-<id>/: chave.priv (Ed25519, PKCS#8), chave.pub (X.509), <chunkId>.bin e <chunkId>.hdr, e
// (E2-04) manifesto.bin, o manifesto cifrado de versão mais alta que recebeu.
// Eventos em eventos-<id>.txt: LIGADO, DESLIGADO, RELIGAR <ms>, STORE, QUOTA, ERRO (e ARRANQUE, CHAVES);
// E2-04: DATA, REMOVIDO, MANIFESTO, POSSE, PAUSA.
//
// E2-04: FETCH → DATA (sem verificar: quem verifica é o líder), DELETE, MANIFESTO (só se a versão for
// superior, escrita atómica, versão anunciada no HB), MANIFESTO?, INVENTARIO? e POSSE?. As operações em
// disco correm todas na mesma thread ("disco"), por ordem de chegada.
//
// Comandos na consola (stdin), para os ensaios:
//   pausa <ms>   congela a réplica durante <ms> (sem HB e sem tratar mensagens), como um kill -STOP / -CONT
//
// Falhas introduzidas de propósito, só para os ensaios (nunca usar em produção):
//   -Dtpf.falha=hash          o ACK leva um hash errado                             (E2-03, ensaio 8)
//   -Dtpf.falha=id:<outro>    o ACK leva o id de outra réplica                      (E2-03, ensaio 9)
//   -Dtpf.falha=ackAntes      publica o ACK antes de gravar e termina logo a seguir (E2-04, falha 3)
public final class ReplicaService {
    private final String id;
    private final URI url;
    private final long quota;
    private volatile String token;                    // só no 1.º registo; esquecido depois do OK
    private final Path dados;
    private final Path eventos;
    private final KeyPair chaves;
    private final String falha = System.getProperty("tpf.falha", "");

    private final HttpClient http = HttpClient.newHttpClient();
    private final ScheduledExecutorService agenda = Executors.newSingleThreadScheduledExecutor(r -> new Thread(r, "agenda"));
    private final ExecutorService envio = Executors.newSingleThreadExecutor(r -> new Thread(r, "envio"));
    private final ExecutorService disco = Executors.newSingleThreadExecutor(r -> new Thread(r, "disco"));

    private long usados;                              // soma dos .bin (protegido por `this`)
    private volatile long versaoManifesto;            // versão do manifesto.bin guardado (0 se nenhum)
    private final Path manifesto;
    private volatile long pausadaAte;                 // comando "pausa <ms>": congelada até este instante
    private volatile WebSocket ws;
    private volatile boolean autenticada;
    private long backoff = Wire.BACKOFF_MIN_MS;       // só usado na thread "agenda"
    private ScheduledFuture<?> hb;

    public static void main(String[] args) throws Exception {
        if (args.length < 3 || args.length > 4) {
            System.out.println("Uso: ReplicaService <id> <url> <quotaBytes> [token]");
            System.out.println("  ex.: ReplicaService r1 ws://localhost:8765 8388608 <token de /replica-token>");
            System.exit(2);
        }
        if (!args[0].matches("[A-Za-z0-9_-]{1,32}")) {
            System.out.println("id inválido: letras, dígitos, - e _, até 32");
            System.exit(2);
        }
        long quota;
        try {
            quota = Long.parseLong(args[2]);
            if (quota < 1) throw new NumberFormatException();
        } catch (NumberFormatException e) {
            System.out.println("quotaBytes inválida: " + args[2]);
            System.exit(2);
            return;
        }
        ReplicaService r = new ReplicaService(args[0], URI.create(args[1]), quota, args.length == 4 ? args[3] : null);
        r.ligar();
        r.consola();                                 // corre até ser terminada
    }

    // stdin: "pausa <ms>" (emula kill -STOP / kill -CONT, que o Windows não tem)
    private void consola() throws InterruptedException {
        try (java.io.BufferedReader in = new java.io.BufferedReader(new java.io.InputStreamReader(System.in, StandardCharsets.UTF_8))) {
            String l;
            while ((l = in.readLine()) != null) {
                String[] p = l.replace("﻿", "").trim().split("\\s+");
                if (p.length == 2 && p[0].equals("pausa")) {
                    long ms = Long.parseLong(p[1]);
                    pausadaAte = System.currentTimeMillis() + ms;
                    evento("PAUSA", ms + " ms sem HB e sem tratar mensagens");
                }
            }
        } catch (IOException | NumberFormatException e) {
            evento("ERRO", "consola: " + e.getMessage());
        }
        Thread.currentThread().join();               // sem stdin (fechado): continua a correr
    }

    // enquanto pausada, a thread que chamar isto fica parada (como um processo com SIGSTOP)
    private void esperarPausa() {
        long falta;
        while ((falta = pausadaAte - System.currentTimeMillis()) > 0) {
            try {
                Thread.sleep(Math.min(falta, 200));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
        }
    }

    ReplicaService(String id, URI url, long quota, String token) throws IOException, GeneralSecurityException {
        this.id = id;
        this.url = url;
        this.quota = quota;
        this.token = token;
        this.dados = Paths.get("dados-" + id);
        this.eventos = Paths.get("eventos-" + id + ".txt");
        this.manifesto = Paths.get("dados-" + id, "manifesto.bin");
        Files.createDirectories(dados);
        try (DirectoryStream<Path> ds = Files.newDirectoryStream(dados, "*.tmp")) {
            for (Path p : ds) Files.deleteIfExists(p);           // escrita interrompida a meio
        }
        this.chaves = carregarOuCriarChaves();
        long u = 0;
        for (String c : inventario()) u += Files.size(dados.resolve(c + ".bin"));
        usados = u;
        if (Files.exists(manifesto)) {
            try {
                versaoManifesto = Wire.Manifesto.decode(Files.readString(manifesto, StandardCharsets.UTF_8).trim()).versao();
            } catch (IllegalArgumentException e) {
                evento("ERRO", "manifesto.bin ilegível: " + e.getMessage());
            }
        }
        evento("ARRANQUE", id + " quota=" + quota + " usados=" + usados + " chunks=" + inventario().size()
                + " manifesto=v" + versaoManifesto + " url=" + url);
    }

    // ------------------------------------------------------------------ chaves Ed25519

    private KeyPair carregarOuCriarChaves() throws IOException, GeneralSecurityException {
        Path priv = dados.resolve("chave.priv"), pub = dados.resolve("chave.pub");
        KeyFactory kf = KeyFactory.getInstance("Ed25519");
        if (Files.exists(priv) && Files.exists(pub)) {
            PrivateKey k = kf.generatePrivate(new PKCS8EncodedKeySpec(Files.readAllBytes(priv)));
            PublicKey p = kf.generatePublic(new X509EncodedKeySpec(Files.readAllBytes(pub)));
            return new KeyPair(p, k);
        }
        KeyPair kp = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        escreverAtomico(priv, kp.getPrivate().getEncoded());
        escreverAtomico(pub, kp.getPublic().getEncoded());
        soDoDono(priv);
        soDoDono(pub);
        evento("CHAVES", "par Ed25519 gerado em " + dados + " (chave.priv PKCS#8, chave.pub X.509, só do dono)");
        return kp;
    }

    // POSIX: rw------- (0600). Windows (NTFS): uma só entrada na ACL, a do dono.
    static void soDoDono(Path f) throws IOException {
        PosixFileAttributeView posix = Files.getFileAttributeView(f, PosixFileAttributeView.class);
        if (posix != null) {
            Files.setPosixFilePermissions(f, PosixFilePermissions.fromString("rw-------"));
            return;
        }
        AclFileAttributeView acl = Files.getFileAttributeView(f, AclFileAttributeView.class);
        if (acl != null) {
            AclEntry so = AclEntry.newBuilder().setType(AclEntryType.ALLOW).setPrincipal(Files.getOwner(f))
                    .setPermissions(EnumSet.of(AclEntryPermission.READ_DATA, AclEntryPermission.READ_ATTRIBUTES,
                            AclEntryPermission.READ_NAMED_ATTRS, AclEntryPermission.READ_ACL, AclEntryPermission.WRITE_ACL,
                            AclEntryPermission.DELETE, AclEntryPermission.SYNCHRONIZE))
                    .build();
            acl.setAcl(List.of(so));
        }
    }

    // ------------------------------------------------------------------ ligação e religação

    void ligar() {
        evento("LIGAR", url.toString());
        http.newWebSocketBuilder().buildAsync(url, new Ouvinte()).whenComplete((w, erro) -> {
            if (erro != null) {
                evento("DESLIGADO", "sem ligação ao hub: " + causa(erro));
                religar();
            }
        });
    }

    // backoff exponencial: 1 s, 2 s, 4 s, … até 30 s; volta a 1 s depois de uma ligação autenticada
    private void religar() {
        agenda.execute(() -> {
            long espera = backoff;
            backoff = Math.min(backoff * 2, Wire.BACKOFF_MAX_MS);
            evento("RELIGAR", String.valueOf(espera));
            agenda.schedule(this::ligar, espera, TimeUnit.MILLISECONDS);
        });
    }

    private final class Ouvinte implements WebSocket.Listener {
        private final StringBuilder parcial = new StringBuilder();

        @Override
        public void onOpen(WebSocket w) {
            ws = w;
            String ola = token == null ? "OLA;" + id
                    : "OLA;" + id + ";" + Base64.getEncoder().encodeToString(chaves.getPublic().getEncoded()) + ";" + token;
            enviar(ola);
            w.request(1);
        }

        @Override
        public CompletionStage<?> onText(WebSocket w, CharSequence data, boolean last) {
            parcial.append(data);                      // um STORE de 64 KB pode chegar em vários pedaços
            if (last) {
                String msg = parcial.toString();
                parcial.setLength(0);
                tratar(msg);
            }
            w.request(1);
            return null;
        }

        @Override
        public CompletionStage<?> onClose(WebSocket w, int codigo, String motivo) {
            perdida("código " + codigo + (motivo.isEmpty() ? "" : ", " + motivo));
            return null;
        }

        @Override
        public void onError(WebSocket w, Throwable erro) {
            perdida(causa(erro));
        }
    }

    private synchronized void perdida(String porque) {
        if (ws == null) return;                        // já tratada (onError e onClose da mesma ligação)
        ws = null;
        autenticada = false;
        if (hb != null) hb.cancel(false);
        evento("DESLIGADO", porque);
        religar();
    }

    // ------------------------------------------------------------------ protocolo

    private void tratar(String msg) {
        esperarPausa();                                // "pausa": as mensagens ficam à espera, como num SIGSTOP
        String[] p = msg.split(";", 2);
        switch (p[0]) {
            case "DESAFIO" -> {
                try {
                    Signature s = Signature.getInstance("Ed25519");
                    s.initSign(chaves.getPrivate());
                    s.update((Wire.PREFIXO_PROVA + id + "|" + p[1]).getBytes(StandardCharsets.UTF_8));
                    enviar("PROVA;" + id + ";" + Base64.getEncoder().encodeToString(s.sign()));
                } catch (GeneralSecurityException e) {
                    evento("ERRO", "assinatura: " + e.getMessage());
                }
            }
            case "OK" -> {
                autenticada = true;
                token = null;                          // registada: as ligações seguintes usam só OLA;<id>
                agenda.execute(() -> backoff = Wire.BACKOFF_MIN_MS);
                enviar("SUB;" + Wire.PREFIXO_REPLICA + id);
                enviar("SUB;" + Wire.TOPICO_CTL);
                evento("LIGADO", "autenticada no hub " + url + " como " + id);
                disco.execute(() -> pub(new Wire.Inventario(id, "0", inventario()).encode()));   // espontâneo: pedido "0"
                synchronized (this) {
                    if (hb != null) hb.cancel(false);
                    hb = agenda.scheduleAtFixedRate(this::heartbeat, 0, Wire.PERIODO_HB_MS, TimeUnit.MILLISECONDS);
                }
            }
            case "STORE" -> disco.execute(() -> store(msg));
            case "FETCH", "DELETE", "MANIFESTO", "MANIFESTO?", "INVENTARIO?", "POSSE?" -> disco.execute(() -> e204(msg));
            case "ERRO" -> evento("ERRO", "o hub recusou: " + (p.length > 1 ? p[1] : ""));
            default -> evento("ERRO", "mensagem desconhecida do hub: «" + p[0] + "»");
        }
    }

    // HB;<id>;<usados>;<quota>;<versaoManifesto>;<enviadoEm>
    // (enviadoEm deixa o líder medir o atraso dos últimos heartbeats e pedir os chunks primeiro à mais rápida)
    private void heartbeat() {
        if (System.currentTimeMillis() < pausadaAte) return;
        long u;
        synchronized (this) {
            u = usados;
        }
        if (autenticada) pub("HB;" + id + ";" + u + ";" + quota + ";" + versaoManifesto + ";" + System.currentTimeMillis());
    }

    // ------------------------------------------------------------------ E2-04 (thread "disco")

    private void e204(String msg) {
        try {
            String tipo = msg.substring(0, msg.indexOf(';'));
            switch (tipo) {
                case "FETCH" -> fetch(Wire.Fetch.decode(msg));
                case "DELETE" -> apagar(Wire.Delete.decode(msg).chunkId());
                case "MANIFESTO" -> guardarManifesto(msg, Wire.Manifesto.decode(msg));
                case "MANIFESTO?" -> {
                    Wire.PedidoManifesto.decode(msg);
                    if (Files.exists(manifesto)) pub(Files.readString(manifesto, StandardCharsets.UTF_8).trim());
                }
                case "INVENTARIO?" -> pub(new Wire.Inventario(id, Wire.PedidoInventario.decode(msg).pedido(), inventario()).encode());
                case "POSSE?" -> posse(Wire.PedidoPosse.decode(msg));
                default -> { }
            }
        } catch (IllegalArgumentException | IOException | GeneralSecurityException e) {
            evento("ERRO", (msg.length() > 24 ? msg.substring(0, 24) + "…" : msg) + ": " + e.getMessage());
        }
    }

    // FETCH: devolve o .bin e os campos do .hdr tal como estão. A réplica não verifica nem corrige: quem
    // verifica (hash e autenticação) é o líder. Se não tiver o chunk, não responde.
    private void fetch(Wire.Fetch f) throws IOException {
        Path fBin = dados.resolve(f.chunkId() + ".bin"), fHdr = dados.resolve(f.chunkId() + ".hdr");
        if (!Files.exists(fBin) || !Files.exists(fHdr)) {
            evento("DATA", f.chunkId() + " não existe: sem resposta");
            return;
        }
        byte[] bin = Files.readAllBytes(fBin);
        String[] h = Files.readString(fHdr, StandardCharsets.UTF_8).trim().split(";", -1);
        if (h.length != 3) {
            evento("ERRO", f.chunkId() + ".hdr ilegível: sem resposta");
            return;
        }
        pub(new Wire.Data(id, f.pedido(), f.chunkId(), Integer.parseInt(h[0]), h[1], h[2],
                Base64.getEncoder().encodeToString(bin)).encode());
        evento("DATA", f.chunkId() + " " + bin.length + " bytes (pedido " + f.pedido() + ")");
    }

    private void apagar(String chunkId) throws IOException {
        Path fBin = dados.resolve(chunkId + ".bin");
        long t = Files.exists(fBin) ? Files.size(fBin) : 0;
        boolean havia = Files.deleteIfExists(fBin);
        Files.deleteIfExists(dados.resolve(chunkId + ".hdr"));
        if (havia) {
            synchronized (this) {
                usados = Math.max(0, usados - t);
            }
        }
        evento("REMOVIDO", chunkId + (havia ? " " + t + " bytes libertados" : " (já não existia)"));
    }

    // só a versão mais alta fica guardada, de forma atómica; a versão passa a ir nos HB
    private void guardarManifesto(String msg, Wire.Manifesto m) throws IOException {
        if (m.versao() <= versaoManifesto) {
            evento("MANIFESTO", "v" + m.versao() + " ignorado (já tenho v" + versaoManifesto + ")");
            return;
        }
        escreverAtomico(manifesto, (msg + "\n").getBytes(StandardCharsets.UTF_8));
        long antes = versaoManifesto;
        versaoManifesto = m.versao();
        evento("MANIFESTO", "v" + m.versao() + " guardado em manifesto.bin (antes v" + antes + ")");
    }

    // POSSE?: SHA-256(nonce || bytes[inicio, inicio+comprimento[) do .bin; sem o chunk não responde
    private void posse(Wire.PedidoPosse q) throws IOException, GeneralSecurityException {
        Path fBin = dados.resolve(q.chunkId() + ".bin");
        if (!Files.exists(fBin)) {
            evento("POSSE", q.chunkId() + " não existe: sem resposta");
            return;
        }
        byte[] bin = Files.readAllBytes(fBin);
        MessageDigest md = MessageDigest.getInstance("SHA-256");
        md.update(Base64.getDecoder().decode(q.nonce()));
        int ini = (int) Math.min(q.inicio(), bin.length);
        int fim = (int) Math.min(q.inicio() + q.comprimento(), bin.length);
        md.update(bin, ini, fim - ini);
        pub(new Wire.Posse(id, q.pedido(), HexFormat.of().formatHex(md.digest())).encode());
        evento("POSSE", q.chunkId() + " bytes " + q.inicio() + "+" + q.comprimento() + " (pedido " + q.pedido() + ")");
    }

    // STORE;<chunkId>;<hdrB64>;<binB64>
    private void store(String msg) {
        String[] p = msg.split(";", -1);
        if (p.length != 4 || !p[1].matches("[0-9a-f]{64}")) {   // o chunkId vira nome de ficheiro: só hex
            evento("ERRO", "STORE mal formado");
            return;
        }
        String chunkId = p[1];
        byte[] hdr, bin;
        try {
            hdr = Base64.getDecoder().decode(p[2]);
            bin = Base64.getDecoder().decode(p[3]);
        } catch (IllegalArgumentException e) {
            evento("ERRO", "STORE " + chunkId + ": Base64 inválido");
            return;
        }
        Path fBin = dados.resolve(chunkId + ".bin"), fHdr = dados.resolve(chunkId + ".hdr");
        try {
            if (Files.exists(fBin) && Files.exists(fHdr)) {
                evento("STORE", chunkId + " já existia: ACK sem reescrever");
                ack(chunkId, sha256(Files.readAllBytes(fBin)));
                return;
            }
            synchronized (this) {
                if (usados + bin.length > quota) {
                    evento("QUOTA", chunkId + " recusado: usados=" + usados + " + " + bin.length + " > quota=" + quota);
                    return;
                }
            }
            String h = sha256(bin);
            if (!h.equals(chunkId)) {
                evento("ERRO", "STORE " + chunkId + " recusado: SHA-256 do .bin é " + h);
                return;
            }
            if (falha.equals("ackAntes")) {                  // falha 3: confirma antes de gravar e morre
                evento("FALHA-INTRODUZIDA", "ackAntes: ACK de " + chunkId + " antes de gravar; a terminar");
                ack(chunkId, h);
                try {
                    Thread.sleep(300);                          // deixa sair o ACK
                } catch (InterruptedException ignorado) { }
                Runtime.getRuntime().halt(9);
            }
            // grava primeiro, de forma atómica; só depois confirma
            escreverAtomico(fBin, bin);
            escreverAtomico(fHdr, hdr);
            synchronized (this) {
                usados += bin.length;
            }
            evento("STORE", chunkId + " " + bin.length + " bytes gravados");
            ack(chunkId, h);
        } catch (IOException | GeneralSecurityException e) {
            evento("ERRO", "STORE " + chunkId + ": " + e.getMessage());
        }
    }

    private void ack(String chunkId, String sha) {
        String quem = id, hash = sha;
        if (falha.equals("hash")) hash = "0".repeat(64);                      // ensaio 8
        if (falha.startsWith("id:")) quem = falha.substring(3);                // ensaio 9
        if (falha.equals("hash") || falha.startsWith("id:")) evento("FALHA-INTRODUZIDA", falha + " no ACK de " + chunkId);
        pub("ACK;" + quem + ";" + chunkId + ";" + hash);
    }

    private void pub(String mensagem) {
        enviar("PUB;" + Wire.TOPICO_LIDER + ";" + mensagem);
    }

    // os envios são serializados numa só thread: o WebSocket do JDK não aceita um sendText enquanto o
    // anterior não terminou
    private void enviar(String s) {
        envio.execute(() -> {
            WebSocket w = ws;
            if (w == null) return;
            try {
                w.sendText(s, true).join();
            } catch (RuntimeException e) {
                evento("ERRO", "envio falhou: " + causa(e));
            }
        });
    }

    // ------------------------------------------------------------------ disco

    private List<String> inventario() {
        List<String> l = new ArrayList<>();
        try (DirectoryStream<Path> ds = Files.newDirectoryStream(dados, "*.bin")) {
            for (Path p : ds) {
                String c = p.getFileName().toString().replace(".bin", "");
                // só chunks (o nome é o SHA-256 em hexadecimal): manifesto.bin não conta
                if (c.matches("[0-9a-f]{64}") && Files.exists(dados.resolve(c + ".hdr"))) l.add(c);
            }
        } catch (IOException e) {
            evento("ERRO", "inventário: " + e.getMessage());
        }
        l.sort(null);
        return l;
    }

    static void escreverAtomico(Path destino, byte[] conteudo) throws IOException {
        Path tmp = destino.resolveSibling(destino.getFileName() + ".tmp");
        try (FileChannel ch = FileChannel.open(tmp, StandardOpenOption.CREATE, StandardOpenOption.WRITE,
                StandardOpenOption.TRUNCATE_EXISTING)) {
            ByteBuffer b = ByteBuffer.wrap(conteudo);
            while (b.hasRemaining()) ch.write(b);
            ch.force(true);
        }
        // no Windows, substituir um ficheiro aberto por outro processo falha por instantes: tenta de novo ~0,5 s
        for (int i = 0; ; i++) {
            try {
                Files.move(tmp, destino, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
                return;
            } catch (java.nio.file.AccessDeniedException e) {
                if (i >= 25) throw e;
                try {
                    Thread.sleep(20);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    throw e;
                }
            }
        }
    }

    static String sha256(byte[] b) throws GeneralSecurityException {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(b));
    }

    private static String causa(Throwable t) {
        while (t.getCause() != null) t = t.getCause();
        return t.getClass().getSimpleName() + (t.getMessage() != null ? ": " + t.getMessage() : "");
    }

    private synchronized void evento(String tipo, String detalhe) {
        String linha = System.currentTimeMillis() + ";" + tipo + ";" + detalhe;
        System.out.println(linha);
        try {
            Files.writeString(eventos, linha + System.lineSeparator(), StandardCharsets.UTF_8,
                    StandardOpenOption.CREATE, StandardOpenOption.APPEND);
        } catch (IOException e) {
            System.out.println("Não foi possível escrever em " + eventos + ": " + e.getMessage());
        }
    }
}
