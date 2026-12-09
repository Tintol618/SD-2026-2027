package tpf;

import net.dv8tion.jda.api.JDA;
import net.dv8tion.jda.api.JDABuilder;
import net.dv8tion.jda.api.entities.Guild;
import net.dv8tion.jda.api.entities.Member;
import net.dv8tion.jda.api.events.interaction.command.SlashCommandInteractionEvent;
import net.dv8tion.jda.api.events.message.MessageReceivedEvent;
import net.dv8tion.jda.api.hooks.ListenerAdapter;
import net.dv8tion.jda.api.interactions.commands.OptionMapping;
import net.dv8tion.jda.api.interactions.commands.OptionType;
import net.dv8tion.jda.api.interactions.commands.build.Commands;
import net.dv8tion.jda.api.interactions.commands.build.SlashCommandData;
import net.dv8tion.jda.api.interactions.commands.build.SubcommandData;
import net.dv8tion.jda.api.requests.GatewayIntent;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardOpenOption;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

// Líder do arquivo: bot Discord com os 7 comandos da especificação.
//   Sprint E2-01: validação dos argumentos e respostas provisórias.
//   Sprint E2-02: caminho de escrita local. /registar, as mensagens em #arquivo e a /rajada passam todos por
//   Arquivo.registar (LSN, registos.log com fsync, chunk aberto, selagem cifrada em selados/).
//   Sprint E2-03: hub pub/sub (WebSocket, porto 8765) no mesmo processo; réplicas registadas com
//   /replica-token e autenticadas por Ed25519; cada chunk selado é colocado em R réplicas (Replicador).
//   /estado, /replica-token e /replica-remover passam a funcionar.
//   Sprint E2-04: reconciliador (reparação, excesso, desafios de posse, manifesto), /recuperar a partir das
//   réplicas, /config r em execução e recuperação total no arranque quando só restam master.key e replicas.txt.
//
// Uso: LeaderBot [guildId]             (token em DISCORD_TOKEN ou no ficheiro token.txt; ver README.md)
//      LeaderBot --teste               (validação dos comandos, chunk, cifra e replicação, sem Discord)
//      LeaderBot --verificar           (abre todos os chunks de selados/ e compara-os com registos.log)
//      LeaderBot --simular <n> <ms>    (n registos sintéticos pelo caminho de escrita, sem Discord)
//      LeaderBot --consola             (líder com hub mas sem Discord: comandos na consola)
public class LeaderBot extends ListenerAdapter {
    static final String CANAL = System.getProperty("tpf.canal", "arquivo");
    static final String PAPEL_ADMIN = System.getProperty("tpf.papel", "admin-arquivo");
    static final Set<String> SO_ADMIN = Set.of("config", "replica-token", "replica-remover", "rajada");
    static final Path EVENTOS = Paths.get("eventos-lider.txt");

    static Lider lider;
    static Arquivo arquivo;

    public static void main(String[] args) throws Exception {
        if (args.length == 1 && args[0].equals("--teste")) {
            boolean a = ComandosTeste.correr();
            boolean b = ChunkCryptoTeste.correr();
            boolean c = ReplicacaoTeste.correr();
            boolean d = RecuperacaoTeste.correr();
            System.exit(a && b && c && d ? 0 : 1);
        }
        if (args.length == 1 && args[0].equals("--consola")) {
            Consola.correr();
            System.exit(0);
        }
        if (args.length == 1 && args[0].equals("--verificar")) {
            System.exit(Verificar.verificar() ? 0 : 1);
        }
        if (args.length == 3 && args[0].equals("--simular")) {
            Verificar.simular(Long.parseLong(args[1]), Long.parseLong(args[2]));
            System.exit(0);
        }
        String token = lerToken();
        String guild = args.length > 0 ? args[0] : System.getenv("TPF_GUILD_ID");
        if (token == null) {
            System.out.println("Uso: LeaderBot [guildId]");
            System.out.println("  O token do bot vem da variável de ambiente DISCORD_TOKEN ou do ficheiro token.txt");
            System.out.println("  (nunca no repositório). O guildId é o ID do servidor de teste (ou TPF_GUILD_ID);");
            System.out.println("  se for omitido e o bot estiver num só servidor, usa esse.");
            System.exit(2);
        }
        long guildId = 0;
        if (guild != null && !guild.isBlank()) {
            try {
                guildId = Long.parseLong(guild.trim());
            } catch (NumberFormatException e) {
                System.out.println("guildId inválido: " + guild);
                System.exit(2);
                return;
            }
        }

        // o arquivo e o hub abrem antes do Discord: sem master.key válida, com registos.log inconsistente
        // ou com o porto do hub ocupado não se arranca
        try {
            lider = Lider.arrancar(LeaderBot::evento);
            arquivo = lider.arquivo;
        } catch (Exception e) {
            evento("ERRO", "arranque recusado: " + e.getMessage());
            System.exit(4);
            return;
        }
        Runtime.getRuntime().addShutdownHook(new Thread(() -> lider.fechar(), "paragem"));

        // GUILD_MESSAGES para receber as mensagens dos canais; MESSAGE_CONTENT (intent privilegiado,
        // ativado no Developer Portal) para ler o seu conteúdo
        JDA jda = JDABuilder.createDefault(token, GatewayIntent.GUILD_MESSAGES, GatewayIntent.MESSAGE_CONTENT)
                .addEventListeners(new LeaderBot())
                .build();
        jda.awaitReady();

        Guild g;
        if (guildId != 0) {
            g = jda.getGuildById(guildId);
        } else if (jda.getGuilds().size() == 1) {
            g = jda.getGuilds().get(0);       // sem guildId: o único servidor onde o bot está
        } else {
            System.out.println("O bot está em " + jda.getGuilds().size() + " servidores; indica o guildId: "
                    + jda.getGuilds().stream().map(x -> x.getName() + " = " + x.getId()).toList());
            g = null;
        }
        if (g == null) {
            System.out.println("Servidor não encontrado. Convida o bot com o URL do README e indica o guildId.");
            jda.shutdown();
            System.exit(3);
            return;
        }
        // comandos de servidor (guild commands): ficam disponíveis de imediato, ao contrário dos globais
        g.updateCommands().addCommands(comandos()).queue(
                cmds -> evento("ARRANQUE", "bot " + jda.getSelfUser().getName() + " online em «" + g.getName()
                        + "»; " + cmds.size() + " comandos registados; canal #" + CANAL + "; papel " + PAPEL_ADMIN),
                erro -> evento("ERRO", "registo dos comandos falhou: " + erro));
    }

    static String lerToken() {
        String t = System.getenv("DISCORD_TOKEN");
        if (t != null && !t.isBlank()) return t.trim();
        Path f = Paths.get("token.txt");
        try {
            if (Files.exists(f)) {
                String s = Files.readString(f, StandardCharsets.UTF_8).trim();
                if (!s.isEmpty()) return s;
            }
        } catch (IOException e) {
            System.out.println("Não foi possível ler token.txt: " + e.getMessage());
        }
        return null;
    }

    // os 7 comandos da especificação; os argumentos numéricos são texto para que o bot (e não só o
    // cliente Discord) valide e recuse valores como "abc" com uma mensagem clara
    static List<SlashCommandData> comandos() {
        return List.of(
                Commands.slash("registar", "Regista um texto no arquivo")
                        .addOption(OptionType.STRING, "texto", "texto a registar", true),
                Commands.slash("estado", "Estado do arquivo: réplicas, ocupação e chunks"),
                Commands.slash("config", "Configuração do arquivo (só admin-arquivo)")
                        .addSubcommands(new SubcommandData("r", "Fator de replicação R")
                                .addOption(OptionType.STRING, "n", "novo valor de R (inteiro >= 1)", true)),
                Commands.slash("recuperar", "Recupera os registos com LSN entre de e ate")
                        .addOption(OptionType.STRING, "de", "primeiro LSN (inteiro >= 1)", true)
                        .addOption(OptionType.STRING, "ate", "último LSN (inteiro >= de)", true),
                Commands.slash("replica-token", "Gera um token de uso único para registar uma réplica (só admin-arquivo)"),
                Commands.slash("replica-remover", "Remove uma réplica do arquivo (só admin-arquivo)")
                        .addOption(OptionType.STRING, "id", "identificador da réplica", true),
                Commands.slash("rajada", "Injeta n registos sintéticos (só admin-arquivo)")
                        .addOption(OptionType.STRING, "n", "número de registos (1..100000)", true)
                        .addOption(OptionType.STRING, "intervalo-ms", "intervalo entre registos em ms (0..60000)", true));
    }

    @Override
    public void onSlashCommandInteraction(SlashCommandInteractionEvent event) {
        String nome = event.getName();
        String sub = event.getSubcommandName();
        Map<String, String> opcoes = new LinkedHashMap<>();
        for (OptionMapping o : event.getOptions()) opcoes.put(o.getName(), o.getAsString());
        String quem = event.getUser().getName();

        if (SO_ADMIN.contains(nome) && !isAdmin(event.getMember())) {
            evento("RECUSADO", "/" + nome + " de " + quem + ": sem o papel " + PAPEL_ADMIN);
            event.reply("⛔ `/" + nome + "` é só para membros com o papel **" + PAPEL_ADMIN + "**.").setEphemeral(true).queue();
            return;
        }
        // /recuperar pode demorar (um FETCH por chunk): a resposta é adiada já, antes de qualquer outra coisa,
        // porque o Discord só espera 3 s pela primeira resposta
        boolean adiado = nome.equals("recuperar");
        if (adiado) event.deferReply().queue();
        String resposta;
        try {
            resposta = tratar(nome, sub, opcoes);
        } catch (IllegalArgumentException e) {
            evento("INVALIDO", "/" + nome + (sub != null ? " " + sub : "") + " " + mostrar(opcoes) + " de " + quem + ": " + e.getMessage());
            if (adiado) event.getHook().sendMessage("❌ " + e.getMessage()).queue();
            else event.reply("❌ " + e.getMessage()).setEphemeral(true).queue();
            return;
        }
        evento("COMANDO", "/" + nome + (sub != null ? " " + sub : "") + " " + mostrar(opcoes) + " de " + quem);
        String canal = event.getChannel().getName();
        switch (nome) {
            case "registar":
                try {
                    // a resposta só sai depois do fsync: o LSN que o utilizador vê já está no disco
                    Registo r = arquivo.registar(quem, canal, opcoes.get("texto").trim());
                    event.reply("✅ Registado com **LSN " + r.lsn() + "**.").queue();
                } catch (IOException e) {
                    event.reply("❌ Não foi possível registar: " + e.getMessage()).setEphemeral(true).queue();
                }
                break;
            case "rajada": {
                long n = Long.parseLong(opcoes.get("n").trim());
                long intervalo = Long.parseLong(opcoes.get("intervalo-ms").trim());
                event.reply("⏳ `/rajada`: a injetar " + n + " registos sintéticos com " + intervalo + " ms de intervalo…").queue();
                rajada(n, intervalo, quem, canal, event.getChannel());
                break;
            }
            case "estado":
                event.reply(lider.estado()).queue();
                break;
            case "config": {
                int n = Integer.parseInt(opcoes.get("n").trim());
                int antigo = lider.configR(n);
                event.reply("⚙️ R: " + antigo + " → **" + n + "**. O reconciliador converge para o novo valor (a cada "
                        + Wire.RECONCILIACAO_MS / 1000 + " s: repara ou remove cópias). Acompanha com `/estado`.").queue();
                break;
            }
            case "recuperar": {
                long de = Long.parseLong(opcoes.get("de").trim());
                long ate = Long.parseLong(opcoes.get("ate").trim());
                // a resposta já foi adiada no início; o trabalho corre numa thread própria
                Thread t = new Thread(() -> {
                    Recovery.Resultado r = lider.recuperar(de, ate);
                    String resumo = Recuperar.resumo(de, ate, r);
                    String texto = Recuperar.texto(r);
                    if (resumo.length() + texto.length() + 10 <= 1900) {
                        event.getHook().sendMessage(resumo + (texto.isEmpty() ? "" : "\n```\n" + texto + "```")).queue();
                    } else {
                        event.getHook().sendMessage(resumo + "\nOs registos vão em anexo.")
                                .addFiles(net.dv8tion.jda.api.utils.FileUpload.fromData(
                                        texto.getBytes(StandardCharsets.UTF_8), "recuperar-" + de + "-" + ate + ".txt"))
                                .queue();
                    }
                }, "recuperar");
                t.start();
                break;
            }
            case "replica-token": {
                // efémera: só quem executou o comando vê o token; o token não vai para os eventos
                String t = lider.gerarToken();
                evento("TOKEN", "gerado por " + quem + " (válido " + Wire.TOKEN_VALIDADE_MS / 60000 + " min, uso único)");
                event.reply("🔑 Token de uso único, válido durante " + Wire.TOKEN_VALIDADE_MS / 60000 + " min:\n`" + t
                        + "`\nEntrega-o a quem vai arrancar a réplica:\n`replica.bat <id> ws://<ip-do-líder>:" + Wire.PORTO
                        + " <quotaBytes> " + t + "`").setEphemeral(true).queue();
                break;
            }
            case "replica-remover": {
                String id = opcoes.get("id").trim();
                try {
                    if (lider.remover(id)) {
                        evento("REMOVIDA", id + " por " + quem + " (chave revogada, fora da colocação)");
                        event.reply("🗑️ Réplica `" + id + "` removida: chave revogada, desligada e fora da colocação."
                                + " As cópias que tinha saíram do catálogo e o reconciliador repõe-nas noutras réplicas.").queue();
                    } else {
                        event.reply("❓ Não há nenhuma réplica `" + id + "`.").setEphemeral(true).queue();
                    }
                } catch (IOException e) {
                    event.reply("❌ Não foi possível remover `" + id + "`: " + e.getMessage()).setEphemeral(true).queue();
                }
                break;
            }
            default:
                event.reply(resposta).queue();
        }
    }

    // a rajada corre numa thread própria para não bloquear a JDA; cada registo passa por Arquivo.registar,
    // tal como um /registar, e no fim publica-se um resumo no canal
    static void rajada(long n, long intervalo, String autor, String canal,
                       net.dv8tion.jda.api.entities.channel.middleman.MessageChannel destino) {
        Thread t = new Thread(() -> {
            long primeiro = -1, ultimo = -1, inicio = System.currentTimeMillis();
            try {
                for (long k = 1; k <= n; k++) {
                    Registo r = arquivo.registar(autor, canal, Verificar.sintetico(k, n));
                    if (primeiro < 0) primeiro = r.lsn();
                    ultimo = r.lsn();
                    if (intervalo > 0) Thread.sleep(intervalo);
                }
                long ms = System.currentTimeMillis() - inicio;
                evento("RAJADA", "n=" + n + ";lsn=" + primeiro + ".." + ultimo + ";ms=" + ms);
                destino.sendMessage("✅ `/rajada` concluída: " + n + " registos, **LSN " + primeiro + ".." + ultimo
                        + "**, em " + ms + " ms.").queue();
            } catch (IOException | InterruptedException e) {
                evento("ERRO", "rajada interrompida em LSN " + ultimo + ": " + e.getMessage());
                destino.sendMessage("❌ `/rajada` interrompida depois do LSN " + ultimo + ": " + e.getMessage()).queue();
            }
        }, "rajada");
        t.start();
    }

    // mensagens enviadas ao canal #arquivo: registadas pelo mesmo caminho de /registar
    // (as de bots, incluindo as do próprio, e as de outros canais são ignoradas)
    @Override
    public void onMessageReceived(MessageReceivedEvent event) {
        if (!event.isFromGuild() || event.getAuthor().isBot() || event.isWebhookMessage()) return;
        if (!event.getChannel().getName().equals(CANAL)) return;
        String texto = event.getMessage().getContentRaw();
        if (texto.isBlank()) return;   // só anexos ou embeds: nada para registar
        try {
            Registo r = arquivo.registar(event.getAuthor().getName(), CANAL, texto);
            event.getMessage().reply("📝 Registado com **LSN " + r.lsn() + "**.").mentionRepliedUser(false).queue();
        } catch (IOException e) {
            event.getMessage().reply("❌ Não foi possível registar: " + e.getMessage()).mentionRepliedUser(false).queue();
        }
    }

    static boolean isAdmin(Member m) {
        return m != null && m.getRoles().stream().anyMatch(r -> r.getName().equalsIgnoreCase(PAPEL_ADMIN));
    }

    // ---------------------------------------------------------------- validação (sem Discord)

    // valida os argumentos e devolve a resposta provisória; lança IllegalArgumentException com a mensagem de erro
    static String tratar(String nome, String sub, Map<String, String> o) {
        switch (nome) {
            case "registar": {
                String texto = obrigatorio(o, "texto").trim();
                if (texto.isEmpty()) throw new IllegalArgumentException("`/registar`: o texto não pode estar vazio.");
                return "`/registar` recebido: texto=«" + resumo(texto, 200) + "»";
            }
            case "estado":
                return "`/estado` recebido";
            case "config": {
                if (!"r".equals(sub)) throw new IllegalArgumentException("`/config`: subcomando desconhecido (usa `/config r <n>`).");
                long r = inteiro(o, "n", 1, 1000);
                return "`/config r` recebido: R=" + r;
            }
            case "recuperar": {
                long de = inteiro(o, "de", 1, Long.MAX_VALUE);
                long ate = inteiro(o, "ate", 1, Long.MAX_VALUE);
                if (de > ate) throw new IllegalArgumentException("`/recuperar`: de=" + de + " é maior do que ate=" + ate + ".");
                return "`/recuperar` recebido: de=" + de + ", ate=" + ate + " — ainda não implementado";
            }
            case "replica-token":
                return "`/replica-token` recebido";
            case "replica-remover": {
                String id = obrigatorio(o, "id").trim();
                if (!id.matches("[A-Za-z0-9_-]{1,32}")) {
                    throw new IllegalArgumentException("`/replica-remover`: id=«" + resumo(id, 40) + "» inválido (letras, dígitos, - e _, até 32).");
                }
                return "`/replica-remover` recebido: id=" + id;
            }
            case "rajada": {
                long n = inteiro(o, "n", 1, 100_000);
                long intervalo = inteiro(o, "intervalo-ms", 0, 60_000);
                return "`/rajada` recebido: n=" + n + ", intervaloMs=" + intervalo;
            }
            default:
                throw new IllegalArgumentException("comando desconhecido: /" + nome);
        }
    }

    static String obrigatorio(Map<String, String> o, String nome) {
        String v = o.get(nome);
        if (v == null) throw new IllegalArgumentException("falta o argumento `" + nome + "`.");
        return v;
    }

    static long inteiro(Map<String, String> o, String nome, long min, long max) {
        String v = obrigatorio(o, nome).trim();
        long x;
        try {
            x = Long.parseLong(v);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("`" + nome + "`=«" + resumo(v, 40) + "» não é um número inteiro.");
        }
        if (x < min || x > max) {
            throw new IllegalArgumentException("`" + nome + "`=" + x + " fora do intervalo ["
                    + min + ", " + (max == Long.MAX_VALUE ? "∞" : String.valueOf(max)) + "].");
        }
        return x;
    }

    // opções para eventos-lider.txt: o texto a registar não fica em claro nos eventos, só o seu tamanho
    static String mostrar(Map<String, String> o) {
        Map<String, String> m = new LinkedHashMap<>(o);
        m.computeIfPresent("texto", (k, v) -> "<" + v.getBytes(StandardCharsets.UTF_8).length + " bytes>");
        return m.toString();
    }

    static String resumo(String s, int max) {
        String t = s.replace('\n', ' ');
        return t.length() <= max ? t : t.substring(0, max - 1) + "…";
    }

    // eventos na consola e em eventos-lider.txt: instante;evento;detalhe
    static synchronized void evento(String tipo, String detalhe) {
        String linha = System.currentTimeMillis() + ";" + tipo + ";" + detalhe;
        System.out.println(linha);
        try {
            Files.writeString(EVENTOS, linha + System.lineSeparator(), StandardCharsets.UTF_8,
                    StandardOpenOption.CREATE, StandardOpenOption.APPEND);
        } catch (IOException e) {
            System.out.println("Não foi possível escrever em " + EVENTOS + ": " + e.getMessage());
        }
    }
}
