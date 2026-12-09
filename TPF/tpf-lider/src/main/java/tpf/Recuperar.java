package tpf;

import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.stream.Collectors;

// Texto da resposta a /recuperar (Discord e consola): resumo com as réplicas usadas, as falhas de integridade e os
// LSN em falta, e os registos ordenados por LSN.
final class Recuperar {
    private static final DateTimeFormatter HORA = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss").withZone(ZoneId.systemDefault());

    private Recuperar() { }

    static String resumo(long de, long ate, Recovery.Resultado r) {
        StringBuilder sb = new StringBuilder();
        sb.append("📦 `/recuperar ").append(de).append(' ').append(ate).append("`: **").append(r.registos().size())
                .append("** registos de ").append(r.replicaPorChunk().size()).append(" chunk(s), lidos das réplicas ")
                .append(new LinkedHashSet<>(r.replicaPorChunk().values())).append(" (sem ler selados/ nem registos.log).");
        if (!r.integridade().isEmpty()) {
            sb.append("\n⚠️ Falhas de integridade contornadas (cópia retirada e reposta pelo reconciliador): ")
                    .append(r.integridade().size()).append(" — ").append(String.join("; ", r.integridade()));
        }
        if (!r.emFalta().isEmpty()) {
            sb.append("\n❓ LSN em falta: ").append(r.emFalta().stream()
                    .map(x -> x[0] == x[1] ? String.valueOf(x[0]) : x[0] + ".." + x[1]).collect(Collectors.joining(", ")))
                    .append(" (ainda no chunk aberto, ou sem cópia válida)");
        }
        return sb.toString();
    }

    static String texto(Recovery.Resultado r) {
        StringBuilder sb = new StringBuilder();
        List<Registo> rs = r.registos();
        for (Registo x : rs) {
            sb.append(x.lsn()).append(" · ").append(HORA.format(Instant.ofEpochMilli(x.instante()))).append(" · ")
                    .append(x.autor()).append(" · ").append(x.texto().replace("```", "'''")).append('\n');
        }
        return sb.toString();
    }
}
