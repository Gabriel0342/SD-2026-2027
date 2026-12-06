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

    private static void printRepairs(List<String> events, Path failuresFile) throws IOException {
        System.out.println("4. Reparações");
        if (failuresFile == null || !Files.exists(failuresFile)) {
            System.out.println("   falhas.txt não indicado; tempos de falha não calculados.");
            return;
        }
        for (String failure : Files.readAllLines(failuresFile, StandardCharsets.UTF_8)) {
            if (failure.isBlank()) continue;
            String[] f = failure.split(";", -1);
            if (f.length != 2) continue;
            long at;
            try { at = Long.parseLong(f[1]); } catch (NumberFormatException e) { continue; }
            long deadAt = 0, firstRepair = Long.MAX_VALUE, lastAck = 0, repaired = 0;
            for (String eventLine : events) {
                String[] event = eventLine.split(";", 3);
                if (event.length != 3) continue;
                long timestamp;
                try { timestamp = Long.parseLong(event[0]); } catch (NumberFormatException e) { continue; }
                if (event[1].equals("ESTADO") && event[2].contains(f[0]) && event[2].contains("-> MORTA"))
                    deadAt = timestamp;
                if (timestamp < at) continue;
                if (event[1].equals("REPARACAO") && event[2].contains(f[0])) {
                    firstRepair = Math.min(firstRepair, timestamp);
                    repaired++;
                }
                if (event[1].equals("ACK") && event[2].contains(f[0])) lastAck = Math.max(lastAck, timestamp);
            }
            System.out.println("   " + f[0] + ": falha=" + at + ", MORTA="
                    + (deadAt == 0 ? "n/a" : deadAt) + ", primeira REPARACAO="
                    + (firstRepair == Long.MAX_VALUE ? "n/a" : firstRepair)
                    + ", último ACK=" + (lastAck == 0 ? "n/a" : lastAck)
                    + ", duração=" + (deadAt == 0 || lastAck == 0 ? "n/a" : (lastAck - deadAt) + "ms")
                    + ", chunks=" + repaired);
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
                for (Path bin : files.filter(p -> p.getFileName().toString().endsWith(".bin")).toList()) {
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
                    if (name.endsWith(".bin")) {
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
