package tpf;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.io.RandomAccessFile;
import java.nio.charset.StandardCharsets;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

// Ensaios da E2-04 (11(a)–11(f) e falhas injetadas 1–6) com processos reais: o líder corre em --consola
// (comandos pelo stdin) e cada réplica é um processo tpf-replica.jar. As falhas são provocadas terminando o
// processo à força (destroyForcibly, o equivalente a kill -9) e a suspensão com o comando "pausa <ms>" da
// réplica (o Windows não tem kill -STOP). Cada ensaio corre numa pasta própria e termina com ArquivoCheck.
//
// Uso (numa pasta de trabalho):
//   java -cp tpf-lider.jar tpf.EnsaiosE204 <tpf-lider.jar> <tpf-replica.jar> [ensaio...]
//   ensaios: a b c d e f f1 f2 f3 f4 f5 f6 (por omissão, todos)
// Resultado na consola, em ensaios-E2-04.txt e em <pasta do ensaio>/arquivocheck.txt.
final class EnsaiosE204 {
    static Path jarLider, jarReplica;
    static final int PORTO = Integer.getInteger("tpf.porto", 8766);
    static final List<String> relatorio = new ArrayList<>();
    static final Map<String, String> metricas = new LinkedHashMap<>();
    static int ok, falhas;
    static final long KB = 1024, MB = 1024 * 1024;

    public static void main(String[] args) throws Exception {
        if (args.length < 2) {
            System.out.println("Uso: java -cp tpf-lider.jar tpf.EnsaiosE204 <tpf-lider.jar> <tpf-replica.jar> [a b c d e f f1 … f6]");
            System.exit(2);
        }
        jarLider = Paths.get(args[0]).toAbsolutePath();
        jarReplica = Paths.get(args[1]).toAbsolutePath();
        Set<String> quais = new LinkedHashSet<>(Arrays.asList(args).subList(2, args.length));
        if (quais.isEmpty()) quais.addAll(List.of("a", "b", "c", "d", "e", "f", "f1", "f2", "f3", "f4", "f5", "f6"));
        long t0 = System.currentTimeMillis();
        for (String q : quais) {
            try {
                switch (q) {
                    case "a" -> ensaioA();
                    case "b" -> ensaioB();
                    case "c" -> ensaioC();
                    case "d" -> ensaioD();
                    case "e" -> ensaioE();
                    case "f" -> ensaioF();
                    case "f1" -> falha1();
                    case "f2" -> falha2();
                    case "f3" -> falha3();
                    case "f4" -> falha4();
                    case "f5" -> falha5();
                    case "f6" -> falha6();
                    default -> linha("?", "ensaio desconhecido: " + q);
                }
            } catch (Throwable e) {
                verifica(false, "ensaio " + q + " interrompido: " + e);
                e.printStackTrace(System.out);
            } finally {
                Cenario.pararTodos();
            }
            gravar();
        }
        linha("", "");
        linha("", "== Métricas");
        for (Map.Entry<String, String> m : metricas.entrySet()) linha("", m.getKey() + ": " + m.getValue());
        linha("", ok + " verificações OK, " + falhas + " falhas, " + (System.currentTimeMillis() - t0) / 1000 + " s");
        gravar();
        System.exit(falhas == 0 ? 0 : 1);
    }

    // ================================================================== 11(a) Figura 4

    static void ensaioA() throws Exception {
        titulo("11(a) Reprodução da Figura 4 (A 8 MB, B 2 MB, C 4 MB, D 6 MB; R = 3; 90 registos em 15 s)");
        Cenario c = new Cenario("a");
        c.lider();
        c.registar("A", 8 * MB);
        c.registar("B", 2 * MB);
        c.registar("C", 4 * MB);
        c.registar("D", 6 * MB);
        c.cmd("rajada 90 166");
        verifica(c.esperar(() -> c.duraveisAte(90), 40_000), "LSN 1–90 selados e DURAVEL");
        verifica(c.esperar(() -> c.todosComR(Set.of("A", "B", "C", "D"), 3), 30_000), "cada chunk com 3 cópias (t=15 da Figura 4)");
        linha("     ", "catálogo: " + c.resumoCatalogo());
        verifica(c.esperar(() -> c.versaoReplica("A") >= 1, 15_000), "manifesto publicado (A guarda v" + c.versaoReplica("A") + ")");
        long vA = c.versaoReplica("A");
        c.matarReplica("A");
        verifica(c.esperarEvento("MORTA", "A ", 30_000), "A declarada MORTA");
        verifica(c.esperar(() -> c.todosComR(Set.of("B", "C", "D"), 3), 40_000), "R reposto sem intervenção (B, C, D)");
        linha("     ", "catálogo: " + c.resumoCatalogo());
        verifica(c.esperar(() -> c.versaoReplica("B") > vA, 40_000), "manifesto novo em B, C e D (v" + c.versaoReplica("B") + " > v" + vA + ")");
        c.cmd("rajada 5 0");
        c.dormir(1500);                                       // LSN 91–95 no chunk aberto (SELAGEM_MS = 5 s)
        c.matarLider();
        c.guardarReferencia();
        c.apagarDiscoDoLider();
        c.arrancarLider();
        c.dormir(3000);
        c.replica("A", 8 * MB, null);                         // A regressa, durante a recolha, com o manifesto antigo
        c.esperarArranque();
        verifica(c.esperarEvento("RECUPERADO", "", 60_000), "RECUPERADO: " + c.ultimo("RECUPERADO"));
        linha("     ", "manifestos recebidos: " + c.ultimo("MANIFESTOS") + "; aceite " + c.ultimo("MANIFESTO-ACEITE"));
        verifica(c.ultimo("RECUPERADO").startsWith("1;90;90"), "recuperados os LSN 1–90 (90 registos)");
        verifica(c.temEvento("MANIFESTO-IGNORADO", "de A"), "manifesto v" + vA + " de A ignorado (" + c.ultimo("MANIFESTO-IGNORADO") + ")");
        verifica(c.esperarEvento("REMOVIDO", "excesso", 40_000), "excesso removido com DELETE: " + c.todos("REMOVIDO", "excesso"));
        verifica(c.esperar(() -> c.todosComR(Set.of("A", "B", "C", "D"), 3), 30_000), "todos os chunks terminam com exatamente 3 cópias");
        linha("     ", "catálogo: " + c.resumoCatalogo());
        verifica(c.maxLsn() == 90, "registos.log reconstruído até ao LSN 90 (91–95 perdidos: estavam no chunk aberto)");
        List<String> ac = c.arquivoCheck(null);
        verifica(ac.stream().anyMatch(l -> l.contains("DURÁVEIS perdidos:") && l.contains(" 0 ")), "ArquivoCheck: 0 registos duráveis perdidos");
        verifica(ac.stream().anyMatch(l -> l.contains("nunca selados") && l.contains("[91..95]")), "ArquivoCheck: 91..95 nunca selados");
        verifica(ac.stream().anyMatch(l -> l.contains(": 0 ocorrências em 0 ficheiros")), "ArquivoCheck: 0 ocorrências de texto em claro");
        metricas.put("11(a) recuperação", c.ultimo("RECUPERADO") + "; ignorado: " + c.ultimo("MANIFESTO-IGNORADO"));
        c.parar();
    }

    // ================================================================== 11(b) colocação e α

    static void ensaioB() throws Exception {
        titulo("11(b) Colocação: /rajada 400 50 até ao primeiro SUBREPLICADO, com α = 0, 1 e 2");
        // quotas à escala 1:10 (800/200/400/600 KB) e chunks de 8 KB, para encher em minutos
        StringBuilder vol = new StringBuilder(), dp = new StringBuilder();
        for (String alfa : List.of("0", "1", "2")) {
            Cenario c = new Cenario("b-alfa" + alfa, "-Dtpf.alfa=" + alfa, "-Dtpf.chunkMaxBytes=8192", "-Dtpf.margemBytes=8192");
            c.lider();
            c.registar("A", 800 * KB);
            c.registar("B", 200 * KB);
            c.registar("C", 400 * KB);
            c.registar("D", 600 * KB);
            long t0 = System.currentTimeMillis();
            List<String> amostras = new ArrayList<>();
            int rajadas = 0;
            while (!c.temEvento("SUBREPLICADO", "") && rajadas < 8) {
                c.cmd("rajada 400 50");
                rajadas++;
                for (int k = 0; k < 2 && !c.temEvento("SUBREPLICADO", ""); k++) {
                    c.dormir(10_000);
                    amostras.add(((System.currentTimeMillis() - t0) / 1000) + " s " + c.ocupacao());
                }
                c.esperar(() -> c.temEvento("RAJADA", "n=400") && c.contar("RAJADA") >= c.rajadas, 25_000);
            }
            c.esperar(() -> c.temEvento("SUBREPLICADO", ""), 15_000);
            long volume = c.volumeDuravelAteSubreplicado();
            Map<String, Double> pct = c.percentagens();
            double desvio = ArquivoCheck.desvio(new ArrayList<>(pct.values()));
            linha("     ", "α=" + alfa + ": " + rajadas + " rajada(s); amostras a cada 10 s:");
            for (String a : amostras) linha("     ", "  " + a);
            linha("     ", "α=" + alfa + ": volume cifrado DURAVEL até ao 1.º SUBREPLICADO = " + String.format(Locale.ROOT, "%.2f MB", volume / (double) MB)
                    + "; ocupação final " + c.ocupacao() + "; desvio-padrão " + String.format(Locale.ROOT, "%.1f pp", desvio));
            verifica(c.temEvento("SUBREPLICADO", ""), "α=" + alfa + ": chegou ao primeiro SUBREPLICADO");
            vol.append(vol.length() == 0 ? "" : " / ").append(String.format(Locale.ROOT, "%.2f", volume / (double) MB));
            dp.append(dp.length() == 0 ? "" : " / ").append(String.format(Locale.ROOT, "%.1f", desvio));
            metricas.put("11(b) α=" + alfa + " ocupação final", c.ocupacao());
            c.arquivoCheck(null);
            c.parar();
        }
        metricas.put("Volume guardado até ao primeiro SUBREPLICADO: α = 0 / 1 / 2 (MB, escala 1:10)", vol.toString());
        metricas.put("Desvio-padrão da ocupação relativa no fim de 11(b): α = 0 / 1 / 2 (pp)", dp.toString());
    }

    // ================================================================== 11(c) falha de réplica

    static void ensaioC() throws Exception {
        titulo("11(c) Falha de uma réplica durante /rajada 300 100 (três vezes, réplicas diferentes; regresso 60 s depois)");
        Cenario c = new Cenario("c", "-Dtpf.chunkMaxBytes=8192");
        c.lider();
        c.registar("A", 8 * MB);
        c.registar("B", 2 * MB);
        c.registar("C", 4 * MB);
        c.registar("D", 6 * MB);
        Set<String> todas = Set.of("A", "B", "C", "D");
        List<Double> inicio = new ArrayList<>(), duracao = new ArrayList<>();
        StringBuilder reparados = new StringBuilder(), removidos = new StringBuilder();
        for (String x : List.of("A", "C", "D")) {
            int remAntes = c.contar("REMOVIDO");
            int n0 = c.eventos().size();
            c.cmd("rajada 300 100");
            c.dormir(8000);
            long tf = c.matarReplica(x);
            Set<String> resto = new LinkedHashSet<>(todas);
            resto.remove(x);
            verifica(c.esperarEventoDesde(n0, "MORTA", x + " ", 30_000), "falha de " + x + ": MORTA");
            verifica(c.esperar(() -> c.contar("RAJADA") >= c.rajadas && c.todosComR(resto, 3), 90_000), "falha de " + x + ": R reposto sem intervenção");
            long tm = c.instante("MORTA", x + " ", n0);
            long t1 = c.primeiro("REPARACAO", "", n0);
            long tu = c.ultimoAckReparacao(n0);
            int nrep = c.chunksReparados(n0);
            inicio.add((t1 - tf) / 1000.0);
            duracao.add((tu - tm) / 1000.0);
            linha("     ", String.format(Locale.ROOT, "%s: MORTA +%.1f s; 1.ª REPARACAO +%.1f s; último ACK +%.1f s (MORTA → último ACK %.1f s); %d chunks reparados",
                    x, (tm - tf) / 1000.0, (t1 - tf) / 1000.0, (tu - tf) / 1000.0, (tu - tm) / 1000.0, nrep));
            reparados.append(reparados.length() == 0 ? "" : " / ").append(nrep);
            long espera = tf + 60_000 - System.currentTimeMillis();
            if (espera > 0) c.dormir(espera);
            c.replica(x, x.equals("A") ? 8 * MB : x.equals("C") ? 4 * MB : 6 * MB, null);
            verifica(c.esperar(() -> c.temEvento("REGRESSO", x + " ") && c.todosComR(todas, 3), 40_000),
                    "regresso de " + x + ": INVENTARIO, excesso removido, todos com exatamente 3 cópias");
            int rem = c.contar("REMOVIDO") - remAntes;
            removidos.append(removidos.length() == 0 ? "" : " / ").append(rem);
            linha("     ", x + " regressou: " + rem + " cópias em excesso removidas (" + c.ultimo("REGRESSO") + ")");
        }
        List<String> ac = c.arquivoCheck(c.dir.resolve("falhas.txt"));
        verifica(ac.stream().anyMatch(l -> l.contains("com < R cópias: 0") && l.contains("> R: 0")), "ArquivoCheck: todos os chunks com exatamente R cópias");
        metricas.put("Início da reparação após a falha de uma réplica (mínimo / médio / máximo, s)", mmm(inicio));
        metricas.put("Duração da reparação, de MORTA ao último ACK (s)", mmm(duracao) + " (mín / méd / máx)");
        metricas.put("11(c) chunks reparados (A / C / D)", reparados.toString());
        metricas.put("11(c) cópias em excesso removidas no regresso (A / C / D)", removidos.toString());
        c.parar();
    }

    // ================================================================== 11(d) alteração de R

    static void ensaioD() throws Exception {
        titulo("11(d) /config r 2 → 4 → 3, depois réplica E de 10 MB e mais 200 registos");
        Cenario c = new Cenario("d", "-Dtpf.chunkMaxBytes=8192");
        c.lider();
        c.registar("A", 8 * MB);
        c.registar("B", 2 * MB);
        c.registar("C", 4 * MB);
        c.registar("D", 6 * MB);
        Set<String> abcd = Set.of("A", "B", "C", "D");
        c.cmd("rajada 200 0");
        verifica(c.esperar(() -> c.duraveisAte(200) && c.todosComR(abcd, 3), 40_000), "200 registos com 3 cópias");
        StringBuilder conv = new StringBuilder();
        for (int r : List.of(2, 4, 3)) {
            long t = System.currentTimeMillis();
            c.cmd("config r " + r);
            boolean ok = c.esperar(() -> c.todosComR(abcd, r), 60_000);
            double s = (System.currentTimeMillis() - t) / 1000.0;
            verifica(ok, "/config r " + r + ": convergiu em " + String.format(Locale.ROOT, "%.1f s", s) + " (" + c.resumoCatalogo() + ")");
            conv.append(conv.length() == 0 ? "" : " / ").append(String.format(Locale.ROOT, "%.1f", s));
        }
        Set<String> antes = c.catalogo().keySet();
        c.registar("E", 10 * MB);
        c.cmd("rajada 200 0");
        Set<String> todas = Set.of("A", "B", "C", "D", "E");
        verifica(c.esperar(() -> c.duraveisAte(400) && c.todosComR(todas, 3), 60_000), "mais 200 registos com 3 cópias");
        Map<String, Set<String>> cat = c.catalogo();
        int novos = 0, comE = 0;
        for (Map.Entry<String, Set<String>> x : cat.entrySet()) {
            if (antes.contains(x.getKey())) continue;
            novos++;
            if (x.getValue().contains("E")) comE++;
        }
        double pe = novos == 0 ? 0 : 100.0 * comE / novos;
        linha("     ", "chunks novos: " + novos + "; com cópia em E: " + comE + String.format(Locale.ROOT, " (%.0f %%)", pe) + "; ocupação " + c.ocupacao());
        verifica(comE > 0, "a réplica E recebeu chunks novos");
        metricas.put("Convergência após /config r (2 / 4 / 3, s)", conv.toString());
        metricas.put("Parte dos chunks novos recebida pela réplica E em 11(d) (%)", String.format(Locale.ROOT, "%.0f (%d de %d)", pe, comE, novos));
        c.arquivoCheck(null);
        c.parar();
    }

    // ================================================================== 11(e) falha do líder

    static void ensaioE() throws Exception {
        titulo("11(e) Falha do líder durante /rajada 300 100, apagamento total e recuperação; depois com um manifesto antigo");
        Cenario c = new Cenario("e", "-Dtpf.chunkMaxBytes=8192");
        c.lider();
        c.registar("A", 8 * MB);
        c.registar("B", 2 * MB);
        c.registar("C", 4 * MB);
        c.registar("D", 6 * MB);
        c.cmd("rajada 40 0");
        verifica(c.esperar(() -> c.versaoReplica("B") >= 1, 30_000), "primeiro manifesto em B");
        Path antigo = c.dir.resolve("manifesto-antigo-B.bin");
        Files.copy(c.dir.resolve("dados-B").resolve("manifesto.bin"), antigo, StandardCopyOption.REPLACE_EXISTING);
        long vAntigo = c.versaoReplica("B");
        c.cmd("rajada 300 100");
        c.dormir(15_000);
        c.matarLider();
        linha("     ", "líder terminado a meio da rajada; último REGISTO " + c.ultimo("REGISTO").split(";")[0] + "; último DURAVEL " + c.ultimoDuravelLsn());
        c.guardarReferencia();
        c.apagarDiscoDoLider();
        c.lider();
        verifica(c.esperarEvento("RECUPERADO", "", 60_000), "RECUPERADO: " + c.ultimo("RECUPERADO"));
        List<String> ac = c.arquivoCheck(null);
        String nunca = linhaCom(ac, "nunca selados"), semDur = linhaCom(ac, "selados sem DURAVEL"), dur = linhaCom(ac, "DURÁVEIS perdidos");
        verifica(dur.contains(" 0 "), "0 registos duráveis perdidos (" + dur.trim() + ")");
        linha("     ", nunca.trim());
        linha("     ", semDur.trim());
        metricas.put("11(e) registos perdidos", nunca.trim() + " · " + semDur.trim() + " · " + dur.trim());
        c.cmd("registar depois da recuperação");
        verifica(c.esperar(() -> c.temEvento("REGISTO", "autor=consola"), 5000) && c.maxLsn() > 0, "o líder retoma a numeração no LSN seguinte ("
                + c.ultimo("REGISTO").split(";")[0] + ")");

        titulo("11(e) variante: manifesto antigo (v" + vAntigo + ") em B antes do arranque");
        c.cmd("rajada 100 50");
        c.dormir(8000);
        c.matarLider();
        long vB = c.versaoReplica("B");
        c.guardarReferencia();
        c.apagarDiscoDoLider();
        Files.copy(antigo, c.dir.resolve("dados-B").resolve("manifesto.bin"), StandardCopyOption.REPLACE_EXISTING);
        c.lider();
        verifica(c.esperarEvento("RECUPERADO", "", 60_000), "RECUPERADO: " + c.ultimo("RECUPERADO"));
        String aceite = c.ultimo("MANIFESTO-ACEITE");
        verifica(!aceite.startsWith("v" + vAntigo + " "), "aceite a versão mais alta (" + aceite + "), não a v" + vAntigo + " de B");
        verifica(c.temEvento("MANIFESTO-IGNORADO", "v" + vAntigo + " de B"), "manifesto antigo de B ignorado (" + c.todos("MANIFESTO-IGNORADO", "de B") + ")");
        List<String> ac2 = c.arquivoCheck(null);
        verifica(linhaCom(ac2, "DURÁVEIS perdidos").contains(" 0 "), "0 registos duráveis perdidos");
        metricas.put("11(e) variante (manifesto antigo)", "aceite " + aceite + "; B tinha v" + vB + " e foi-lhe posto v" + vAntigo);
        c.parar();
    }

    // ================================================================== 11(f) adulteração

    static void ensaioF() throws Exception {
        titulo("11(f) Adulteração: 1 byte num .bin de B, dois .bin trocados em C, três .bin apagados em D (sem os terminar)");
        Cenario c = new Cenario("f", "-Dtpf.chunkMaxBytes=8192");
        c.lider();
        c.registar("A", 8 * MB);
        c.registar("B", 2 * MB);
        c.registar("C", 4 * MB);
        c.registar("D", 6 * MB);
        Set<String> todas = Set.of("A", "B", "C", "D");
        c.cmd("rajada 300 0");
        verifica(c.esperar(() -> c.duraveisAte(300) && c.todosComR(todas, 3), 60_000), "300 registos com 3 cópias");
        c.dormir(6000);
        List<Path> b = c.bins("B"), cc = c.bins("C"), d = c.bins("D");
        Path alterado = b.get(0);
        try (RandomAccessFile f = new RandomAccessFile(alterado.toFile(), "rw")) {
            f.seek(100);
            int x = f.read();
            f.seek(100);
            f.write(x ^ 0xff);
        }
        byte[] c0 = Files.readAllBytes(cc.get(0)), c1 = Files.readAllBytes(cc.get(1));
        Files.write(cc.get(0), c1);
        Files.write(cc.get(1), c0);
        for (int i = 0; i < 3; i++) Files.delete(d.get(i));
        Files.delete(d.get(0).resolveSibling(nome(d.get(0)) + ".hdr"));
        long t0 = System.currentTimeMillis();
        int n0 = c.eventos().size();
        linha("     ", "B: byte 100 de " + nome(alterado) + "; C: " + nome(cc.get(0)) + " ↔ " + nome(cc.get(1)) + "; D: apagados "
                + nome(d.get(0)) + ", " + nome(d.get(1)) + ", " + nome(d.get(2)) + " (t0=" + t0 + ")");
        c.cmd("recuperar 1 300");
        c.esperar(() -> c.temEvento("RECUPERAR", "lsn=1..300"), 120_000);
        linha("     ", "/recuperar 1 300: " + c.ultimo("RECUPERAR"));
        c.dormir(180_000);
        Map<String, String> quem = new LinkedHashMap<>();
        quem.put(nome(alterado) + " em B (byte alterado)", c.detecao(nome(alterado), "B", n0, t0));
        quem.put(nome(cc.get(0)) + " em C (trocado)", c.detecao(nome(cc.get(0)), "C", n0, t0));
        quem.put(nome(cc.get(1)) + " em C (trocado)", c.detecao(nome(cc.get(1)), "C", n0, t0));
        for (int i = 0; i < 3; i++) quem.put(nome(d.get(i)) + " em D (apagado)", c.detecao(nome(d.get(i)), "D", n0, t0));
        for (Map.Entry<String, String> x : quem.entrySet()) linha("     ", x.getKey() + ": " + x.getValue());
        verifica(c.todosComR(todas, 3), "todas as cópias repostas automaticamente (todos os chunks com 3 cópias no catálogo)");
        List<String> ac = c.arquivoCheck(null);
        verifica(ac.stream().anyMatch(l -> l.contains("com < R cópias: 0")), "ArquivoCheck: nenhum chunk com menos de R cópias de facto");
        verifica(ac.stream().anyMatch(l -> l.contains("registos.log final: 300 registos")), "nenhum registo perdido (registos.log com os 300)");
        metricas.put("11(f) deteções", quem.toString());
        c.parar();
    }

    // ================================================================== falhas injetadas

    static void falha1() throws Exception {
        // em localhost o ACK chega em milissegundos: com chunks de 1 KB (≈ 70 por segundo) e rajada sem intervalo,
        // várias escolhas acontecem antes do ACK da anterior, que é a janela em que a reserva importa
        titulo("Falha 1: reserva de espaço desativada (reservados sempre 0), /rajada 200 0 com chunks de 1 KB");
        for (String falha : List.of("", "semReserva")) {
            Cenario c = new Cenario("f1" + (falha.isEmpty() ? "-correto" : "-semReserva"), "-Dtpf.chunkMaxBytes=1024", "-Dtpf.margemBytes=4096",
                    falha.isEmpty() ? "-Dtpf.x=0" : "-Dtpf.falha=" + falha);
            c.lider();
            c.registar("A", 256 * KB);
            c.registar("B", 48 * KB);
            c.registar("C", 96 * KB);
            c.registar("D", 160 * KB);
            c.cmd("rajada 200 0");
            c.esperar(() -> c.temEvento("RAJADA", "n=200"), 30_000);
            c.dormir(12_000);
            List<String> ac = c.arquivoCheck(null);
            int quota = c.contarReplicas("QUOTA");
            linha("     ", (falha.isEmpty() ? "código correto" : "falha 1") + ": STORE recusados por QUOTA nas réplicas = " + quota
                    + "; ACK-REJEITADO/SUBREPLICADO = " + c.contar("SUBREPLICADO") + "; " + linhaCom(ac, "chunks no catálogo").trim());
            metricas.put("Falha 1 " + (falha.isEmpty() ? "(correto)" : "(semReserva)") + " recusas por QUOTA", String.valueOf(quota));
            c.parar();
        }
    }

    static void falha2() throws Exception {
        titulo("Falha 2: chunkId calculado sobre o texto em claro");
        Cenario c = new Cenario("f2", "-Dtpf.chunkMaxBytes=8192", "-Dtpf.falha=idClaro");
        c.lider();
        c.registar("A", 8 * MB);
        c.registar("B", 2 * MB);
        c.registar("C", 4 * MB);
        c.cmd("rajada 60 0");
        c.dormir(12_000);
        int recusas = c.contarReplicas("SHA-256 do .bin");
        List<String> ac = c.arquivoCheck(null);
        linha("     ", "STORE recusados pelas réplicas (hash ≠ chunkId): " + recusas + "; DURAVEL: " + c.contar("DURAVEL") + "; " + linhaCom(ac, "chunks no catálogo").trim());
        verifica(recusas > 0 && c.contar("DURAVEL") == 0, "falha 2: as réplicas recusam todos os STORE e nenhum chunk fica DURAVEL");
        metricas.put("Falha 2 (idClaro)", recusas + " STORE recusados; 0 DURAVEL");
        c.parar();
    }

    static void falha3() throws Exception {
        titulo("Falha 3: réplica que publica ACK antes de gravar, terminada logo após o ACK");
        Cenario c = new Cenario("f3", "-Dtpf.chunkMaxBytes=8192");
        c.lider();
        c.registar("A", 8 * MB);
        c.registar("B", 2 * MB);
        c.registar("C", 4 * MB);
        String tx = c.token();
        c.replica("X", 6 * MB, tx, "-Dtpf.falha=ackAntes");
        c.esperar(() -> c.temEvento("LIGADA", "X "), 10_000);
        c.cmd("rajada 30 0");
        c.esperar(() -> !c.processoVivo("X"), 20_000);
        long tx0 = System.currentTimeMillis();
        c.dormir(1500);
        List<String> ac = c.arquivoCheck(null);
        String difere = linhaCom(ac, "difere das pastas");
        linha("     ", "logo depois do ACK falso: " + difere.trim() + " · " + c.resumoCatalogo());
        Files.writeString(c.dir.resolve("falhas.txt"), "X;" + tx0 + "\n", StandardOpenOption.CREATE, StandardOpenOption.APPEND);
        verifica(c.esperarEvento("MORTA", "X ", 30_000), "X declarada MORTA (" + c.ultimo("MORTA") + ")");
        verifica(c.esperar(() -> c.todosComR(Set.of("A", "B", "C"), 3), 40_000), "cópias repostas nas outras réplicas");
        List<String> ac2 = c.arquivoCheck(c.dir.resolve("falhas.txt"));
        linha("     ", "depois da reparação: " + linhaCom(ac2, "difere das pastas").trim());
        metricas.put("Falha 3 (ackAntes)", "logo a seguir: " + difere.trim() + "; depois: " + linhaCom(ac2, "difere das pastas").trim());
        c.parar();
    }

    static void falha4() throws Exception {
        titulo("Falha 4: reconciliador que só conta cópias em réplicas VIVA; réplica suspensa 10 s (MORTA_MS = 30 s, como no Enquadramento)");
        for (String falha : List.of("", "soVivas")) {
            Cenario c = new Cenario("f4" + (falha.isEmpty() ? "-correto" : "-soVivas"), "-Dtpf.chunkMaxBytes=8192", "-Dtpf.mortaMs=30000",
                    falha.isEmpty() ? "-Dtpf.x=0" : "-Dtpf.falha=" + falha);
            c.lider();
            c.registar("A", 8 * MB);
            c.registar("B", 2 * MB);
            c.registar("C", 4 * MB);
            c.registar("D", 6 * MB);
            c.cmd("rajada 100 0");
            c.esperar(() -> c.duraveisAte(100) && c.todosComR(Set.of("A", "B", "C", "D"), 3), 40_000);
            c.dormir(3000);
            int n0 = c.eventos().size();
            c.pausa("C", 10_000);
            c.dormir(25_000);
            int rep = c.contarDesde(n0, "REPARACAO"), rem = c.contarDesde(n0, "REMOVIDO");
            boolean suspeita = c.contarDesde(n0, "ESTADO", "C VIVA -> SUSPEITA") > 0;
            linha("     ", (falha.isEmpty() ? "código correto" : "falha 4") + ": C passou a SUSPEITA=" + suspeita + "; REPARACAO=" + rep
                    + "; REMOVIDO (excesso)=" + rem + "; MORTA=" + c.contarDesde(n0, "MORTA"));
            if (falha.isEmpty()) verifica(suspeita && rep == 0, "código correto: SUSPEITA não provoca reparações");
            else verifica(rep > 0 && rem > 0, "falha 4: reparações durante a suspensão e remoção do excesso no regresso");
            metricas.put("Falha 4 " + (falha.isEmpty() ? "(correto)" : "(soVivas)"), "REPARACAO=" + rep + "; REMOVIDO=" + rem);
            c.parar();
        }
    }

    static void falha5() throws Exception {
        titulo("Falha 5: recuperarTudo aceita o primeiro manifesto recebido (ensaio 11(e) com manifestos antigos)");
        Cenario c = new Cenario("f5", "-Dtpf.chunkMaxBytes=8192");
        c.lider();
        c.registar("A", 8 * MB);
        c.registar("B", 2 * MB);
        c.registar("C", 4 * MB);
        c.registar("D", 6 * MB);
        c.cmd("rajada 40 0");
        verifica(c.esperar(() -> c.versaoReplica("A") >= 1, 30_000), "primeiro manifesto");
        Map<String, byte[]> antigos = new HashMap<>();
        for (String x : List.of("A", "B", "C")) antigos.put(x, Files.readAllBytes(c.dir.resolve("dados-" + x).resolve("manifesto.bin")));
        long vAntigo = c.versaoReplica("A");
        c.cmd("rajada 200 20");
        c.esperar(() -> c.temEvento("RAJADA", "n=200"), 30_000);
        c.esperar(() -> c.duraveisAte(240), 20_000);
        c.dormir(8000);
        c.matarLider();
        c.guardarReferencia();
        c.apagarDiscoDoLider();
        for (Map.Entry<String, byte[]> x : antigos.entrySet()) Files.write(c.dir.resolve("dados-" + x.getKey()).resolve("manifesto.bin"), x.getValue());
        long vD = c.versaoReplica("D");
        c.pausa("D", 5000);                                   // D (a única com o manifesto novo) responde depois das outras
        c.liderCom("-Dtpf.falha=primeiroManifesto");
        verifica(c.esperarEvento("RECUPERADO", "", 60_000), "RECUPERADO: " + c.ultimo("RECUPERADO"));
        String aceite = c.ultimo("MANIFESTO-ACEITE");
        int fora = c.contar("RECUPERADO-FORA-DO-MANIFESTO");
        linha("     ", "manifestos recebidos: " + c.ultimo("MANIFESTOS"));
        linha("     ", "aceite: " + aceite + " (D tinha v" + vD + "); chunks que o manifesto aceite não tinha e foram reconhecidos pelo inventário: " + fora);
        verifica(aceite.startsWith("v" + vAntigo + " ") && vD > vAntigo, "falha 5: aceitou o manifesto antigo v" + vAntigo + " em vez do v" + vD);
        metricas.put("Falha 5 (primeiroManifesto)", "aceite " + aceite + "; " + fora + " chunks fora do manifesto aceite");
        c.arquivoCheck(null);
        c.parar();
    }

    static void falha6() throws Exception {
        titulo("Falha 6: nonce fixo (12 bytes a zero) em todos os chunks");
        Cenario c = new Cenario("f6", "-Dtpf.chunkMaxBytes=8192", "-Dtpf.falha=nonceFixo");
        c.lider();
        c.registar("A", 8 * MB);
        c.registar("B", 2 * MB);
        c.registar("C", 4 * MB);
        c.cmd("rajada 100 0");
        c.esperar(() -> c.duraveisAte(100), 30_000);
        Set<String> nonces = new LinkedHashSet<>();
        for (Path p : c.bins("A")) {
            String[] h = Files.readString(p.resolveSibling(nome(p) + ".hdr")).trim().split(";");
            nonces.add(h[2]);
        }
        List<String> ac = c.arquivoCheck(null);
        linha("     ", "nonces distintos nos .hdr de A: " + nonces + "; " + linhaCom(ac, "ocorrências em").trim());
        verifica(nonces.size() == 1 && ac.stream().anyMatch(l -> l.contains(": 0 ocorrências em 0 ficheiros")),
                "falha 6: todos os chunks com o mesmo nonce, e o ArquivoCheck não a deteta");
        metricas.put("Falha 6 (nonceFixo)", "nonces distintos " + nonces.size() + "; ArquivoCheck: " + linhaCom(ac, "ocorrências em").trim());
        c.parar();
    }

    // ================================================================== infraestrutura

    static String linhaCom(List<String> l, String s) {
        for (String x : l) if (x.contains(s)) return x;
        return "";
    }

    static String nome(Path p) {
        return p.getFileName().toString().replace(".bin", "");
    }

    static String mmm(List<Double> v) {
        if (v.isEmpty()) return "-";
        double mi = Double.MAX_VALUE, ma = 0, s = 0;
        for (double x : v) { mi = Math.min(mi, x); ma = Math.max(ma, x); s += x; }
        return String.format(Locale.ROOT, "%.1f / %.1f / %.1f", mi, s / v.size(), ma);
    }

    static void titulo(String t) {
        linha("", "");
        linha("", "== " + t);
    }

    static void verifica(boolean c, String nome) {
        linha(c ? "OK   " : "FALHA", nome);
        if (c) ok++; else falhas++;
    }

    static synchronized void linha(String pre, String s) {
        String l = (pre.isEmpty() ? "" : pre + " ") + s;
        System.out.println(l);
        relatorio.add(l);
    }

    static synchronized void gravar() {
        try {
            Files.write(Paths.get("ensaios-E2-04.txt"), relatorio, StandardCharsets.UTF_8);
        } catch (IOException ignorado) { }
    }

    // um processo com stdin para comandos e a saída copiada para um ficheiro
    static final class Proc {
        final Process p;
        final BufferedWriter in;
        final List<String> linhas = new CopyOnWriteArrayList<>();

        Proc(List<String> cmd, Path dir, Path log) throws IOException {
            p = new ProcessBuilder(cmd).directory(dir.toFile()).redirectErrorStream(true).start();
            in = new BufferedWriter(new OutputStreamWriter(p.getOutputStream(), StandardCharsets.UTF_8));
            Thread t = new Thread(() -> {
                try (BufferedReader r = new BufferedReader(new InputStreamReader(p.getInputStream(), StandardCharsets.UTF_8));
                     BufferedWriter w = Files.newBufferedWriter(log, StandardCharsets.UTF_8, StandardOpenOption.CREATE, StandardOpenOption.APPEND)) {
                    String l;
                    while ((l = r.readLine()) != null) {
                        linhas.add(l);
                        w.write(l);
                        w.newLine();
                        w.flush();
                    }
                } catch (IOException ignorado) { }
            }, "saida");
            t.setDaemon(true);
            t.start();
        }

        void cmd(String s) throws IOException {
            in.write(s);
            in.newLine();
            in.flush();
        }

        void matar() throws InterruptedException {
            p.destroyForcibly();
            p.waitFor(10, TimeUnit.SECONDS);
        }
    }

    // um ensaio: a pasta, o líder e as réplicas
    static final class Cenario {
        static final List<Cenario> abertos = new CopyOnWriteArrayList<>();

        final Path dir;
        final List<String> props;
        Proc lider;
        final Map<String, Proc> reps = new TreeMap<>();
        final Map<String, Long> quotas = new HashMap<>();
        int rajadas;

        Cenario(String nome, String... props) throws IOException {
            this.dir = Paths.get("e204-" + nome + "-" + System.currentTimeMillis() % 100000).toAbsolutePath();
            Files.createDirectories(dir);
            this.props = List.of(props);
            abertos.add(this);
            linha("     ", "pasta " + dir.getFileName() + (props.length == 0 ? "" : " " + String.join(" ", props)));
        }

        static void pararTodos() {
            for (Cenario c : abertos) c.parar();
            abertos.clear();
        }

        List<String> java() {
            List<String> l = new ArrayList<>();
            l.add(Paths.get(System.getProperty("java.home"), "bin", "java").toString());
            l.add("-Dstdout.encoding=UTF-8");
            l.add("-Dtpf.porto=" + PORTO);
            return l;
        }

        void lider() throws Exception {
            liderCom();
        }

        void liderCom(String... extra) throws Exception {
            arrancarLider(extra);
            esperarArranque();
        }

        // sem esperar (na recuperação total, para uma réplica regressar durante a recolha dos manifestos)
        void arrancarLider(String... extra) throws Exception {
            List<String> cmd = java();
            cmd.addAll(props);
            cmd.addAll(List.of(extra));
            cmd.addAll(List.of("-jar", jarLider.toString(), "--consola"));
            lider = new Proc(cmd, dir, dir.resolve("lider-consola.log"));
        }

        void esperarArranque() throws Exception {
            if (!esperar(() -> temEvento("RECONCILIADOR", "") && contar("RECONCILIADOR") > contarArranques, 90_000)) {
                throw new IllegalStateException("o líder não arrancou (ver " + dir.resolve("lider-consola.log") + ")");
            }
            contarArranques = contar("RECONCILIADOR");
        }

        int contarArranques;

        void cmd(String s) throws IOException {
            if (s.startsWith("rajada")) rajadas++;
            lider.cmd(s);
        }

        String token() throws Exception {
            int n = lider.linhas.size();
            lider.cmd("token");
            long fim = System.currentTimeMillis() + 10_000;
            while (System.currentTimeMillis() < fim) {
                for (int i = n; i < lider.linhas.size(); i++) {
                    String l = lider.linhas.get(i);
                    if (l.startsWith("token: ")) return l.substring(7).trim();
                }
                Thread.sleep(50);
            }
            throw new IllegalStateException("sem token");
        }

        void registar(String id, long quota) throws Exception {
            replica(id, quota, token());
            if (!esperar(() -> temEvento("LIGADA", id + " "), 15_000)) throw new IllegalStateException(id + " não se ligou");
        }

        void replica(String id, long quota, String token, String... extra) throws Exception {
            List<String> cmd = java();
            cmd.addAll(props.stream().filter(p -> p.startsWith("-Dtpf.periodoHbMs")).toList());
            cmd.addAll(List.of(extra));
            cmd.addAll(List.of("-jar", jarReplica.toString(), id, "ws://localhost:" + PORTO, String.valueOf(quota)));
            if (token != null) cmd.add(token);
            quotas.put(id, quota);
            reps.put(id, new Proc(cmd, dir, dir.resolve("replica-" + id + ".log")));
        }

        boolean processoVivo(String id) {
            Proc p = reps.get(id);
            return p != null && p.p.isAlive();
        }

        long matarReplica(String id) throws Exception {
            long t = System.currentTimeMillis();
            Files.writeString(dir.resolve("falhas.txt"), id + ";" + t + "\n", StandardCharsets.UTF_8, StandardOpenOption.CREATE, StandardOpenOption.APPEND);
            Proc p = reps.remove(id);
            if (p != null) p.matar();
            linha("     ", "réplica " + id + " terminada à força em t=" + t);
            return t;
        }

        void pausa(String id, long ms) throws IOException {
            reps.get(id).cmd("pausa " + ms);
            linha("     ", "réplica " + id + " suspensa " + ms + " ms (comando pausa)");
        }

        void matarLider() throws Exception {
            lider.matar();
            linha("     ", "líder terminado à força em t=" + System.currentTimeMillis());
        }

        // antes de apagar o disco do líder: o registos.log e os eventos ficam em referencia/ para o ArquivoCheck
        void guardarReferencia() throws IOException {
            Path ref = Files.createDirectories(dir.resolve("referencia"));
            for (String f : List.of("registos.log", "eventos-lider.txt", "catalogo.txt")) {
                Path src = dir.resolve(f);
                if (!Files.exists(src)) continue;
                Path dst = ref.resolve(f);
                if (f.equals("eventos-lider.txt") && Files.exists(dst)) {
                    Files.write(dst, Files.readAllBytes(src), StandardOpenOption.APPEND);
                } else {
                    Files.copy(src, dst, StandardCopyOption.REPLACE_EXISTING);
                }
            }
        }

        // "o disco do líder perdeu-se": fica só master.key e replicas.txt
        void apagarDiscoDoLider() throws IOException {
            for (String f : List.of("registos.log", "catalogo.txt", "desafios.txt", "manifesto.versao", "eventos-lider.txt", "lider.lock")) {
                Files.deleteIfExists(dir.resolve(f));
            }
            Path s = dir.resolve("selados");
            if (Files.isDirectory(s)) {
                try (DirectoryStream<Path> ds = Files.newDirectoryStream(s)) {
                    for (Path p : ds) Files.delete(p);
                }
                Files.delete(s);
            }
            contarArranques = 0;
            linha("     ", "disco do líder apagado (ficam master.key e replicas.txt)");
        }

        void parar() {
            try {
                if (lider != null && lider.p.isAlive()) lider.matar();
                for (Proc p : reps.values()) p.matar();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            reps.clear();
        }

        void dormir(long ms) throws InterruptedException {
            Thread.sleep(ms);
        }

        boolean esperar(BooleanSupplier c, long ms) throws InterruptedException {
            long fim = System.currentTimeMillis() + ms;
            while (System.currentTimeMillis() < fim) {
                if (c.getAsBoolean()) return true;
                Thread.sleep(250);
            }
            return c.getAsBoolean();
        }

        // ---------------------------------------------------------------- leitura dos ficheiros

        List<String[]> eventos() {
            List<String[]> l = new ArrayList<>();
            try {
                ArquivoCheck.lerEventos(dir.resolve("eventos-lider.txt"), l);
            } catch (IOException ignorado) { }
            return l;
        }

        boolean temEvento(String tipo, String contem) {
            return contarDesde(0, tipo, contem) > 0;
        }

        boolean esperarEvento(String tipo, String contem, long ms) throws InterruptedException {
            return esperar(() -> temEvento(tipo, contem), ms);
        }

        boolean esperarEventoDesde(int n, String tipo, String contem, long ms) throws InterruptedException {
            return esperar(() -> contarDesde(n, tipo, contem) > 0, ms);
        }

        int contar(String tipo) {
            return contarDesde(0, tipo, "");
        }

        int contarDesde(int n, String tipo) {
            return contarDesde(n, tipo, "");
        }

        int contarDesde(int n, String tipo, String contem) {
            List<String[]> l = eventos();
            int k = 0;
            for (int i = n; i < l.size(); i++) if (l.get(i)[1].equals(tipo) && l.get(i)[2].contains(contem)) k++;
            return k;
        }

        String ultimo(String tipo) {
            List<String[]> l = eventos();
            for (int i = l.size() - 1; i >= 0; i--) if (l.get(i)[1].equals(tipo)) return l.get(i)[2];
            return "";
        }

        String todos(String tipo, String contem) {
            List<String> r = new ArrayList<>();
            for (String[] e : eventos()) if (e[1].equals(tipo) && e[2].contains(contem)) r.add(LeaderBot.resumo(e[2], 40));
            return r.size() + " " + (r.size() > 4 ? r.subList(0, 4) + "…" : r);
        }

        long instante(String tipo, String contem, int desde) {
            List<String[]> l = eventos();
            for (int i = desde; i < l.size(); i++) if (l.get(i)[1].equals(tipo) && l.get(i)[2].contains(contem)) return Long.parseLong(l.get(i)[0]);
            return -1;
        }

        long primeiro(String tipo, String contem, int desde) {
            return instante(tipo, contem, desde);
        }

        long ultimoAckReparacao(int desde) {
            long t = -1;
            for (String[] e : eventos().subList(Math.min(desde, eventos().size()), eventos().size())) {
                if (e[1].equals("ACK") && e[2].endsWith("reparação")) t = Long.parseLong(e[0]);
            }
            return t;
        }

        int chunksReparados(int desde) {
            Set<String> s = new LinkedHashSet<>();
            List<String[]> l = eventos();
            for (int i = desde; i < l.size(); i++) if (l.get(i)[1].equals("REPARACAO")) s.add(l.get(i)[2].split(";")[0]);
            return s.size();
        }

        String ultimoDuravelLsn() {
            Map<String, String> lsn = new HashMap<>();
            String ult = "";
            for (String[] e : eventos()) {
                if (e[1].equals("SELADO")) lsn.put(ArquivoCheck.campo(e[2], "chunkId="), ArquivoCheck.campo(e[2], "lsn="));
                if (e[1].equals("DURAVEL")) ult = lsn.getOrDefault(e[2].split(" ")[0], "?");
            }
            return ult;
        }

        // chunkId → réplicas (catalogo.txt)
        Map<String, Set<String>> catalogo() {
            Map<String, Set<String>> m = new LinkedHashMap<>();
            try {
                Path f = dir.resolve("catalogo.txt");
                if (!Files.exists(f)) return m;
                for (String l : Files.readAllLines(f)) {
                    if (l.isBlank()) continue;
                    EntradaCatalogo e = EntradaCatalogo.deLinha(l.trim());
                    m.put(e.chunkId, new LinkedHashSet<>(e.replicas));
                }
            } catch (Exception ignorado) { }
            return m;
        }

        boolean duraveisAte(long lsn) {
            try {
                Path f = dir.resolve("catalogo.txt");
                if (!Files.exists(f)) return false;
                long max = 0;
                for (String l : Files.readAllLines(f)) {
                    if (l.isBlank()) continue;
                    EntradaCatalogo e = EntradaCatalogo.deLinha(l.trim());
                    if (e.estado != EntradaCatalogo.Estado.DURAVEL) return false;
                    max = Math.max(max, e.lsnAte);
                }
                return max >= lsn;
            } catch (Exception e) {
                return false;
            }
        }

        // todos os chunks do catálogo com exatamente r cópias, todas em réplicas de `vivas`
        boolean todosComR(Set<String> vivas, int r) {
            Map<String, Set<String>> m = catalogo();
            if (m.isEmpty()) return false;
            for (Set<String> s : m.values()) if (s.size() != r || !vivas.containsAll(s)) return false;
            return true;
        }

        String resumoCatalogo() {
            Map<String, Integer> por = new TreeMap<>();
            for (Set<String> s : catalogo().values()) por.merge(s.size() + " cópias", 1, Integer::sum);
            return catalogo().size() + " chunks " + por;
        }

        long maxLsn() {
            try {
                return ArquivoCheck.registos(dir.resolve("registos.log")).lastKey();
            } catch (Exception e) {
                return 0;
            }
        }

        long versaoReplica(String id) {
            try {
                Path f = dir.resolve("dados-" + id).resolve("manifesto.bin");
                return Files.exists(f) ? Wire.Manifesto.decode(Files.readString(f).trim()).versao() : 0;
            } catch (Exception e) {
                return 0;
            }
        }

        List<Path> bins(String id) throws IOException {
            List<Path> l = new ArrayList<>();
            for (String c : ArquivoCheck.chunks(dir.resolve("dados-" + id))) l.add(dir.resolve("dados-" + id).resolve(c + ".bin"));
            l.sort(null);
            return l;
        }

        String ocupacao() {
            StringBuilder sb = new StringBuilder();
            for (Map.Entry<String, Double> x : percentagens().entrySet()) {
                sb.append(sb.length() == 0 ? "" : " ").append(x.getKey()).append('=').append(String.format(Locale.ROOT, "%.0f%%", x.getValue()));
            }
            return sb.toString();
        }

        Map<String, Double> percentagens() {
            Map<String, Double> m = new TreeMap<>();
            for (Map.Entry<String, Long> q : quotas.entrySet()) {
                long u = 0;
                try {
                    for (Path p : bins(q.getKey())) u += Files.size(p);
                } catch (IOException ignorado) { }
                m.put(q.getKey(), 100.0 * u / q.getValue());
            }
            return m;
        }

        // bytes cifrados (únicos) dos chunks que ficaram DURAVEL antes do primeiro SUBREPLICADO
        long volumeDuravelAteSubreplicado() {
            Map<String, Long> tam = new HashMap<>();
            long v = 0;
            for (String[] e : eventos()) {
                if (e[1].equals("SELADO")) tam.put(ArquivoCheck.campo(e[2], "chunkId="), Long.parseLong(ArquivoCheck.campo(e[2], "cifrado=")));
                if (e[1].equals("SUBREPLICADO")) break;
                if (e[1].equals("DURAVEL")) v += tam.getOrDefault(e[2].split(" ")[0], 0L);
            }
            return v;
        }

        int contarReplicas(String texto) {
            int n = 0;
            for (String id : quotas.keySet()) {
                try {
                    Path f = dir.resolve("eventos-" + id + ".txt");
                    if (Files.exists(f)) for (String l : Files.readAllLines(f)) if (l.contains(texto)) n++;
                } catch (IOException ignorado) { }
            }
            return n;
        }

        // quem detetou a alteração de um chunk numa réplica, e quando (segundos depois de t0)
        String detecao(String chunkId, String replica, int desde, long t0) {
            List<String[]> l = eventos();
            for (int i = desde; i < l.size(); i++) {
                String[] e = l.get(i);
                boolean deste = e[2].startsWith(chunkId) && (e[2].contains(";" + replica + ";") || e[2].contains(" " + replica + " ") || e[2].endsWith(" " + replica));
                if (deste && (e[1].equals("INTEGRIDADE") || e[1].equals("POSSE_FALHOU") || e[1].equals("INVENTARIO-EM-FALTA"))) {
                    long t = Long.parseLong(e[0]);
                    String reposta = "";
                    for (int j = i; j < l.size(); j++) {
                        if (l.get(j)[1].equals("ACK") && l.get(j)[2].startsWith(chunkId) && l.get(j)[2].endsWith("reparação")) {
                            reposta = String.format(Locale.ROOT, "; reposta em +%.1f s", (Long.parseLong(l.get(j)[0]) - t0) / 1000.0);
                            break;
                        }
                    }
                    return String.format(Locale.ROOT, "%s em +%.1f s%s", e[1], (t - t0) / 1000.0, reposta);
                }
            }
            return "não detetado";
        }

        List<String> arquivoCheck(Path falhas) throws IOException {
            ArquivoCheck a = new ArquivoCheck(dir);
            a.acrescentarReplicas(dir);
            if (falhas != null && Files.exists(falhas)) a.falhasTxt(falhas);
            List<String> out = a.correr();
            Files.write(dir.resolve("arquivocheck.txt"), out, StandardCharsets.UTF_8);
            for (String l : out) if (l.startsWith("==") || l.contains("perdidos") || l.contains("ocorrências") || l.contains("com < R")
                    || l.contains("desvio-padrão") || l.contains("difere")) linha("     ", "[ArquivoCheck] " + l);
            return out;
        }
    }
}
