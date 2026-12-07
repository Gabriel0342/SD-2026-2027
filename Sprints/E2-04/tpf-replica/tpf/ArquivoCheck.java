package tpf;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Offline analysis of a leader archive and the replica folders; never edits input files. */
public final class ArquivoCheck {
    private record ChunkRange(long from, long to, String state, Set<String> catalogReplicas) { }
    private record Replica(Path dir, String id, long used, long quota, Set<String> chunks) { }

    private ArquivoCheck() { }

    public static void main(String[] args) throws Exception {
        if (args.length < 2) {
            System.err.println("Usage: ArquivoCheck <pastaLider> <pastaReplica>... [falhas.txt]");
            System.exit(2);
        }
        Path leader = Path.of(args[0]);
        List<Path> replicaDirs = new ArrayList<>();
        Path failuresFile = null;
        for (int i = 1; i < args.length; i++) {
            Path candidate = Path.of(args[i]);
            if (args[i].toLowerCase().endsWith(".txt") && i == args.length - 1) failuresFile = candidate;
            else replicaDirs.add(candidate);
        }
        new ArquivoCheck().analyze(leader, replicaDirs, failuresFile);
    }

    private void analyze(Path leader, List<Path> replicaDirs, Path failuresFile) throws IOException {
        Map<String, ChunkRange> catalog = readCatalog(leader.resolve("catalogo.txt"));
        List<Replica> replicas = readReplicas(replicaDirs);
        List<String> leaderEvents = readLines(leader.resolve("eventos-lider.txt"));
        Map<Long, String> logRecords = readLog(leader.resolve("registos.log"));
        printDurability(leaderEvents, logRecords);
        printReplication(catalog, replicas);
        printOccupancy(replicas);
        printRepairs(leaderEvents, failuresFile);
        printZeroKnowledge(leader.resolve("registos.log"), replicas);
        printIntegrity(leader, leaderEvents, replicas);
    }

    private static void printDurability(List<String> events, Map<Long, String> log) {
        Set<Long> accepted = new HashSet<>();
        Map<Long, String> sealedByLsn = new HashMap<>();
        Set<String> durable = new HashSet<>();
        for (String line : events) {
            String[] fields = line.split(";", 3);
            if (fields.length < 3) continue;
            String event = fields[1], detail = fields[2];
            if (event.equals("REGISTO")) {
                String value = value(detail, "lsn");
                if (value != null) try { accepted.add(Long.parseLong(value)); } catch (NumberFormatException ignored) { }
            } else if (event.equals("SELADO")) {
                String id = value(detail, "chunk"), range = value(detail, "lsn");
                if (id == null || range == null) continue;
                String[] ends = range.split("-", -1);
                if (ends.length != 2) continue;
                try {
                    long from = Long.parseLong(ends[0]), to = Long.parseLong(ends[1]);
                    for (long lsn = from; lsn <= to; lsn++) sealedByLsn.put(lsn, id);
                } catch (NumberFormatException ignored) { }
            } else if (event.equals("DURAVEL")) {
                durable.add(detail.trim());
            }
        }
        Set<Long> missing = new java.util.TreeSet<>(accepted);
        missing.removeAll(log.keySet());
        List<Long> neverSealed = new ArrayList<>(), notDurable = new ArrayList<>();
        for (long lsn : missing) {
            String chunk = sealedByLsn.get(lsn);
            if (chunk == null) neverSealed.add(lsn);
            else if (!durable.contains(chunk)) notDurable.add(lsn);
        }
        System.out.println("1. Durabilidade");
        System.out.println("   LSNs aceites ausentes do registos.log: " + missing.size());
        System.out.println("   Nunca selados: " + ranges(neverSealed));
        System.out.println("   Selados sem DURAVEL: " + ranges(notDurable));
        System.out.println("   Nota: a comparação usa eventos REGISTO da pasta fornecida como execução de referência.");
    }

    private static void printReplication(Map<String, ChunkRange> catalog, List<Replica> replicas) {
        System.out.println("2. Replicação final");
        int under = 0, exact = 0, excess = 0;
        for (Map.Entry<String, ChunkRange> item : catalog.entrySet()) {
            List<String> actual = replicas.stream().filter(r -> r.chunks().contains(item.getKey()))
                    .map(Replica::id).sorted().toList();
            int count = actual.size();
            if (count < Wire.R) under++;
            else if (count == Wire.R) exact++;
            else excess++;
            System.out.println("   " + item.getKey() + " catalogo=" + item.getValue().catalogReplicas()
                    + " real=" + actual);
        }
        System.out.println("   Chunks <R / =R / >R (R=" + Wire.R + "): " + under + " / " + exact + " / " + excess);
    }

    private static void printOccupancy(List<Replica> replicas) {
        System.out.println("3. Ocupação");
        List<Double> percentages = new ArrayList<>();
        for (Replica replica : replicas) {
            double percent = replica.quota() == 0 ? 0 : 100.0 * replica.used() / replica.quota();
            percentages.add(percent);
            System.out.printf("   %s: %d / %d bytes (%.2f%%)%n",
                    replica.id(), replica.used(), replica.quota(), percent);
        }
        double mean = percentages.stream().mapToDouble(Double::doubleValue).average().orElse(0);
        double variance = percentages.stream().mapToDouble(value -> Math.pow(value - mean, 2)).average().orElse(0);
        System.out.printf("   Desvio-padrão: %.2f pontos percentuais%n", Math.sqrt(variance));
    }

    /** One line of eventos-lider.txt: instante;evento;detalhe. */
    private record Event(long at, String name, String detail) {
        /** Detail fields, separated by ';' (REPARACAO) or by spaces (ACK, INVENTARIO, REMOVIDO...). */
        List<String> fields() { return List.of(detail.trim().split("[; ]+")); }
        boolean is(String event, String replica) { return name.equals(event) && detail.trim().equals(replica); }
    }

    /** A REPARACAO;<chunkId>;<origem>;<destino> event. */
    private record Repair(long at, String chunkId, String destination) { }

    private static List<Event> parseEvents(List<String> lines) {
        List<Event> result = new ArrayList<>();
        for (String line : lines) {
            String[] f = line.split(";", 3);
            if (f.length != 3) continue;
            try { result.add(new Event(Long.parseLong(f[0]), f[1], f[2])); }
            catch (NumberFormatException ignored) { }
        }
        return result;
    }

    /**
     * For each line <replica>;<instante> of falhas.txt: when the replica was declared MORTA, the
     * first REPARACAO of a chunk it held, the last ACK of those repairs (the ACK of the chunk by the
     * repair's destination) and how many chunks were repaired. The repairs counted are those made
     * between MORTA and the replica's return (REGRESSO), for the chunks it held when it failed.
     */
    private static void printRepairs(List<String> lines, Path failuresFile) throws IOException {
        System.out.println("4. Reparações");
        if (failuresFile == null || !Files.exists(failuresFile)) {
            System.out.println("   falhas.txt não indicado; tempos de falha não calculados.");
            return;
        }
        List<Event> events = parseEvents(lines);
        for (String failure : readLines(failuresFile)) {
            if (failure.isBlank()) continue;
            String[] f = failure.trim().split(";", -1);
            if (f.length != 2) continue;
            String replica = f[0].trim();
            long failedAt;
            try { failedAt = Long.parseLong(f[1].trim()); } catch (NumberFormatException e) { continue; }

            // Chunks the replica held when it failed: confirmed by its ACK or found in its INVENTARIO,
            // and not removed from it before the failure.
            Set<String> held = new HashSet<>();
            for (Event event : events) {
                List<String> fields = event.fields();
                if (event.at() > failedAt || fields.size() < 2 || !fields.get(1).equals(replica)) continue;
                switch (event.name()) {
                    case "ACK", "INVENTARIO" -> held.add(fields.get(0));
                    case "REMOVIDO", "POSSE_FALHOU", "STORE_TARDIO_REMOVIDO" -> held.remove(fields.get(0));
                    default -> { }
                }
            }

            long deadAt = events.stream().filter(e -> e.at() >= failedAt && e.is("MORTA", replica))
                    .mapToLong(Event::at).min().orElse(0);
            if (deadAt == 0) {
                System.out.println("   " + replica + ": falha=" + failedAt + ", MORTA não registada depois da falha");
                continue;
            }
            long backAt = events.stream().filter(e -> e.at() > deadAt && e.is("REGRESSO", replica))
                    .mapToLong(Event::at).min().orElse(Long.MAX_VALUE);

            List<Repair> repairs = new ArrayList<>();
            for (Event event : events) {
                if (!event.name().equals("REPARACAO") || event.at() < deadAt || event.at() >= backAt) continue;
                List<String> fields = event.fields();
                if (fields.size() < 3) continue;
                // Without any ACK/INVENTARIO of the replica before the failure, every repair is counted.
                if (held.isEmpty() || held.contains(fields.get(0)))
                    repairs.add(new Repair(event.at(), fields.get(0), fields.get(2)));
            }

            long firstRepair = repairs.stream().mapToLong(Repair::at).min().orElse(0);
            long lastAck = 0;
            int unconfirmed = 0;
            Set<String> repaired = new HashSet<>();
            for (Repair repair : repairs) {
                long ackAt = events.stream()
                        .filter(e -> e.name().equals("ACK") && e.at() >= repair.at()
                                && e.fields().size() >= 2 && e.fields().get(0).equals(repair.chunkId())
                                && e.fields().get(1).equals(repair.destination()))
                        .mapToLong(Event::at).min().orElse(0);
                if (ackAt == 0) { unconfirmed++; continue; }
                lastAck = Math.max(lastAck, ackAt);
                repaired.add(repair.chunkId());
            }

            System.out.println("   " + replica + ": falha=" + failedAt
                    + ", MORTA=" + deadAt + " (+" + (deadAt - failedAt) + " ms)"
                    + ", primeira REPARACAO=" + (firstRepair == 0 ? "n/a"
                            : firstRepair + " (+" + (firstRepair - failedAt) + " ms após a falha)")
                    + ", último ACK=" + (lastAck == 0 ? "n/a" : lastAck)
                    + ", duração de MORTA ao último ACK=" + (lastAck == 0 ? "n/a" : (lastAck - deadAt) + " ms")
                    + ", chunks reparados=" + repaired.size()
                    + (unconfirmed == 0 ? "" : ", REPARACAO sem ACK=" + unconfirmed)
                    + (held.isEmpty() ? " (sem ACK/INVENTARIO da réplica antes da falha: contadas todas as reparações)" : ""));
        }
    }

    private static void printZeroKnowledge(Path logFile, List<Replica> replicas) throws IOException {
        Map<Long, String> records = readLog(logFile);
        List<String> plaintext = records.values().stream().filter(text -> text.length() > 8).toList();
        int occurrences = 0;
        for (Replica replica : replicas) {
            try (var files = Files.list(replica.dir())) {
                for (Path file : files.filter(Files::isRegularFile).toList()) {
                    byte[] content = Files.readAllBytes(file);
                    String raw = new String(content, StandardCharsets.UTF_8);
                    for (String text : plaintext) if (raw.contains(text)) occurrences++;
                }
            }
        }
        System.out.println("5. Zero-knowledge");
        System.out.println("   Textos do log com mais de 8 caracteres encontrados nas réplicas: " + occurrences);
    }

    private static void printIntegrity(Path leaderDir, List<String> leaderEvents, List<Replica> replicas) throws IOException {
        System.out.println("6. Integridade");
        List<String> failures = new ArrayList<>();
        for (String line : leaderEvents) {
            if (line.contains(";INTEGRIDADE;") || line.contains(";POSSE_FALHOU;")) failures.add(line);
        }
        for (Replica replica : replicas) {
            for (String line : readLines(replica.dir().resolve("eventos-" + replica.id() + ".txt"))) {
                if (line.contains("INTEGRIDADE") || line.contains("POSSE_FALHOU")) failures.add(replica.id() + ";" + line);
            }
            try (var files = Files.list(replica.dir())) {
                for (Path bin : files.filter(p -> isChunkFile(p.getFileName().toString())).toList()) {
                    String id = bin.getFileName().toString().replaceFirst("\\.bin$", "");
                    String hash = java.util.HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
                            .digest(Files.readAllBytes(bin)));
                    if (!hash.equals(id)) failures.add(replica.id() + ";HASH_MISMATCH;" + id);
                }
            } catch (java.security.NoSuchAlgorithmException e) {
                throw new IllegalStateException("SHA-256 is unavailable", e);
            }
        }
        Path sealed = leaderDir.resolve("selados");
        Map<String, String> nonceOwners = new HashMap<>();
        if (Files.isDirectory(sealed)) {
            try (var files = Files.list(sealed)) {
                for (Path header : files.filter(p -> p.getFileName().toString().endsWith(".hdr")).toList()) {
                    String[] fields = Files.readString(header, StandardCharsets.US_ASCII).trim().split(";", -1);
                    if (fields.length != 3) continue;
                    String chunkId = header.getFileName().toString().replaceFirst("\\.hdr$", "");
                    byte[] nonce;
                    try { nonce = java.util.Base64.getDecoder().decode(fields[2]); }
                    catch (IllegalArgumentException ignored) { continue; }
                    boolean zero = true;
                    for (byte value : nonce) zero &= value == 0;
                    if (zero) failures.add("lider;NONCE_ZERO;" + chunkId);
                    String nonceText = fields[2];
                    String previous = nonceOwners.putIfAbsent(nonceText, chunkId);
                    if (previous != null) failures.add("lider;NONCE_REUSE;" + previous + ";" + chunkId);
                }
            }
        }
        if (failures.isEmpty()) System.out.println("   Sem eventos INTEGRIDADE ou POSSE_FALHOU.");
        else failures.forEach(line -> System.out.println("   " + line));
    }

    private static Map<String, ChunkRange> readCatalog(Path file) throws IOException {
        Map<String, ChunkRange> result = new java.util.LinkedHashMap<>();
        for (String line : readLines(file)) {
            String[] f = line.split(";", -1);
            if (f.length != 6) continue;
            try {
                Set<String> ids = f[4].isBlank() ? Set.of()
                        : new HashSet<>(List.of(f[4].split(",")));
                result.put(f[0], new ChunkRange(Long.parseLong(f[1]), Long.parseLong(f[2]), f[5], ids));
            } catch (IllegalArgumentException ignored) { }
        }
        return result;
    }

    private static List<Replica> readReplicas(List<Path> dirs) throws IOException {
        List<Replica> result = new ArrayList<>();
        for (Path dir : dirs) {
            if (!Files.isDirectory(dir)) throw new IOException("replica folder does not exist: " + dir);
            String id = dir.getFileName().toString().replaceFirst("^dados-", "");
            Path eventFile;
            try (var files = Files.list(dir)) {
                eventFile = files.filter(p -> p.getFileName().toString().startsWith("eventos-"))
                        .findFirst().orElse(null);
            }
            if (eventFile != null) id = eventFile.getFileName().toString()
                    .replaceFirst("^eventos-", "").replaceFirst("\\.txt$", "");
            Set<String> chunks = new HashSet<>();
            long used = 0;
            try (var files = Files.list(dir)) {
                for (Path file : files.filter(Files::isRegularFile).toList()) {
                    String name = file.getFileName().toString();
                    if (isChunkFile(name)) {
                        chunks.add(name.substring(0, name.length() - 4));
                        used += Files.size(file);
                    } else if (name.equals("manifesto.bin")) {
                        used += Files.size(file);
                    }
                }
            }
            long quota = 0;
            Path quotaFile = dir.resolve("quota.txt");
            if (Files.exists(quotaFile)) {
                try { quota = Long.parseLong(Files.readString(quotaFile).replace("\uFEFF", "").trim()); }
                catch (NumberFormatException e) { throw new IOException("invalid quota in " + quotaFile, e); }
            }
            result.add(new Replica(dir, id, used, quota, Set.copyOf(chunks)));
        }
        return result;
    }

    /** <chunkId>.bin: manifesto.bin is not a chunk (its name is not a SHA-256). */
    private static boolean isChunkFile(String name) {
        return name.matches("[0-9a-f]{64}\\.bin");
    }

    private static Map<Long, String> readLog(Path file) throws IOException {
        Map<Long, String> result = new HashMap<>();
        for (String line : readLines(file)) {
            try {
                String[] f = line.split(";", 5);
                if (f.length == 5) result.put(Long.parseLong(f[0]),
                        new String(java.util.Base64.getDecoder().decode(f[4]), StandardCharsets.UTF_8));
            } catch (IllegalArgumentException ignored) { }
        }
        return result;
    }

    private static List<String> readLines(Path file) throws IOException {
        if (!Files.exists(file)) return List.of();
        List<String> lines = Files.readAllLines(file, StandardCharsets.UTF_8);
        if (!lines.isEmpty() && lines.get(0).startsWith("\uFEFF")) lines.set(0, lines.get(0).substring(1));
        return lines;
    }

    private static String value(String detail, String key) {
        String prefix = key + "=";
        for (String part : detail.split(" ")) if (part.startsWith(prefix)) return part.substring(prefix.length());
        return null;
    }

    private static String ranges(List<Long> values) {
        if (values.isEmpty()) return "nenhum";
        values.sort(Comparator.naturalOrder());
        List<String> ranges = new ArrayList<>();
        long start = values.get(0), last = start;
        for (int i = 1; i < values.size(); i++) {
            long next = values.get(i);
            if (next == last + 1) last = next;
            else {
                ranges.add(formatRange(start, last));
                start = last = next;
            }
        }
        ranges.add(formatRange(start, last));
        return String.join(", ", ranges);
    }

    private static String formatRange(long from, long to) {
        return from == to ? Long.toString(from) : from + "-" + to;
    }
}
