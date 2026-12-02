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
        System.out.println("Consola do líder (sem Discord). Comandos: token | estado | registar <texto> | rajada <n> <ms> | remover <id> | sair");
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
                        long de = -1, ate = -1;
                        for (long k = 1; k <= n; k++) {
                            ate = l.arquivo.registar("consola", "consola", Verificar.sintetico(k, n)).lsn();
                            if (de < 0) de = ate;
                            if (ms > 0) Thread.sleep(ms);
                        }
                        LeaderBot.evento("RAJADA", "n=" + n + ";lsn=" + de + ".." + ate);
                    }
                    case "remover" -> {
                        if (p.length < 2) { System.out.println("uso: remover <id>"); continue; }
                        System.out.println(l.remover(p[1].trim()) ? "removida" : "não existe");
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
