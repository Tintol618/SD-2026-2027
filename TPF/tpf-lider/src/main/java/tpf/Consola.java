package tpf;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;

// LeaderBot --consola: o líder completo (arquivo + hub + replicação) sem o Discord, com os comandos
// escritos na consola. Serve para ensaiar as réplicas sem depender do servidor de teste.
//   token                 gera um token de uso único (como /replica-token)
//   estado                como /estado
//   registar <texto>      como /registar
//   rajada <n> <ms>       como /rajada
//   remover <id>          como /replica-remover
//   config r <n>          como /config r <n>
//   recuperar <de> <ate>  como /recuperar
//   sair
final class Consola {
    private Consola() { }

    static void correr() throws Exception {
        Lider l;
        try {
            l = Lider.arrancar(LeaderBot::evento);
        } catch (Exception e) {
            LeaderBot.evento("ERRO", "arranque recusado: " + e.getMessage());
            System.exit(4);
            return;
        }
        LeaderBot.lider = l;
        LeaderBot.arquivo = l.arquivo;
        Runtime.getRuntime().addShutdownHook(new Thread(l::fechar, "paragem"));
        System.out.println("Consola do líder (sem Discord). Comandos: token | estado | registar <texto> | rajada <n> <ms>"
                + " | remover <id> | config r <n> | recuperar <de> <ate> | sair");
        BufferedReader in = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8));
        String linha;
        while ((linha = in.readLine()) != null) {
            String[] p = linha.replace("﻿", "").trim().split("\\s+", 2);   // sem o BOM que alguns terminais enviam
            try {
                switch (p[0]) {
                    case "" -> { }
                    case "token" -> {
                        String t = l.gerarToken();
                        LeaderBot.evento("TOKEN", "gerado na consola (válido " + Wire.TOKEN_VALIDADE_MS / 60000 + " min, uso único)");
                        System.out.println("token: " + t);
                        System.out.println("replica.bat <id> ws://localhost:" + Wire.PORTO + " <quotaBytes> " + t);
                    }
                    case "estado" -> System.out.println(l.estado().replace("**", "").replace("`", ""));
                    case "registar" -> {
                        if (p.length < 2 || p[1].isBlank()) { System.out.println("uso: registar <texto>"); continue; }
                        System.out.println("LSN " + l.arquivo.registar("consola", "consola", p[1]).lsn());
                    }
                    case "rajada" -> {
                        String[] q = p.length > 1 ? p[1].split("\\s+") : new String[0];
                        if (q.length != 2) { System.out.println("uso: rajada <n> <ms>"); continue; }
                        long n = Long.parseLong(q[0]), ms = Long.parseLong(q[1]);
                        // numa thread própria, como no Discord: a consola continua a aceitar comandos
                        new Thread(() -> {
                            long de = -1, ate = -1, t0 = System.currentTimeMillis();
                            try {
                                for (long k = 1; k <= n; k++) {
                                    ate = l.arquivo.registar("consola", "consola", Verificar.sintetico(k, n)).lsn();
                                    if (de < 0) de = ate;
                                    if (ms > 0) Thread.sleep(ms);
                                }
                                LeaderBot.evento("RAJADA", "n=" + n + ";lsn=" + de + ".." + ate + ";ms=" + (System.currentTimeMillis() - t0));
                            } catch (Exception e) {
                                LeaderBot.evento("ERRO", "rajada interrompida em LSN " + ate + ": " + e.getMessage());
                            }
                        }, "rajada").start();
                    }
                    case "remover" -> {
                        if (p.length < 2) { System.out.println("uso: remover <id>"); continue; }
                        System.out.println(l.remover(p[1].trim()) ? "removida" : "não existe");
                    }
                    case "config" -> {
                        String[] q = p.length > 1 ? p[1].split("\\s+") : new String[0];
                        if (q.length != 2 || !q[0].equals("r")) { System.out.println("uso: config r <n>"); continue; }
                        int n = Integer.parseInt(q[1]);
                        if (n < 1) { System.out.println("R tem de ser >= 1"); continue; }
                        System.out.println("R " + l.configR(n) + " -> " + n);
                    }
                    case "recuperar" -> {
                        String[] q = p.length > 1 ? p[1].split("\\s+") : new String[0];
                        if (q.length != 2) { System.out.println("uso: recuperar <de> <ate>"); continue; }
                        long de = Long.parseLong(q[0]), ate = Long.parseLong(q[1]);
                        if (de < 1 || ate < de) { System.out.println("intervalo inválido"); continue; }
                        Recovery.Resultado r = l.recuperar(de, ate);
                        System.out.println(Recuperar.resumo(de, ate, r).replace("**", "").replace("`", ""));
                        if (q.length == 2 && ate - de < 20) System.out.print(Recuperar.texto(r));
                    }
                    case "sair" -> { return; }
                    default -> System.out.println("comando desconhecido");
                }
            } catch (Exception e) {
                System.out.println("erro: " + e.getMessage());
            }
        }
    }
}
