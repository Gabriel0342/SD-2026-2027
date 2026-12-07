package tpf;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Leader-only catalog of sealed chunks and the replicas that ACKed them. */
public final class Catalog {
    private static final int MANIFEST_MAGIC = 0x5450464d;
    private static final int MANIFEST_VERSION = 1;

    public static final class Entry {
        public final String chunkId;
        public final long lsnFrom, lsnTo, size;
        private final Set<String> replicas = new LinkedHashSet<>();
        private String state;

        Entry(String id, long from, long to, long size, Set<String> replicas, String state) {
            chunkId = id;
            lsnFrom = from;
            lsnTo = to;
            this.size = size;
            this.replicas.addAll(replicas);
            this.state = state;
        }

        public synchronized Set<String> replicas() { return Set.copyOf(replicas); }
        public synchronized String state() { return state; }
        synchronized boolean confirm(String id) { return replicas.add(id); }
        synchronized boolean removeReplica(String id) { return replicas.remove(id); }
        synchronized boolean contains(String id) { return replicas.contains(id); }
        synchronized void state(String next) { state = next; }
        String line() {
            return chunkId + ";" + lsnFrom + ";" + lsnTo + ";" + size + ";"
                    + String.join(",", replicas()) + ";" + state();
        }
    }

    private final Path file;
    private final Map<String, Entry> entries = new LinkedHashMap<>();

    public Catalog(Path file) throws IOException {
        this.file = file.toAbsolutePath().normalize();
        Path parent = this.file.getParent();
        if (parent != null) Files.createDirectories(parent);
        if (Files.exists(this.file)) load();
    }

    public synchronized Entry adicionar(String chunkId, long from, long to, long size) throws IOException {
        validateEntry(chunkId, from, to, size);
        Entry existing = entries.get(chunkId);
        if (existing != null) return existing;
        Entry entry = new Entry(chunkId, from, to, size, Set.of(), "SELADO");
        entries.put(chunkId, entry);
        gravarAtomico();
        return entry;
    }

    public synchronized boolean confirmar(String chunkId, String replicaId) throws IOException {
        Entry entry = require(chunkId);
        boolean changed = entry.confirm(validateReplicaId(replicaId));
        if (changed) gravarAtomico();
        return changed;
    }

    public synchronized boolean adicionarReplica(String chunkId, String replicaId) throws IOException {
        return confirmar(chunkId, replicaId);
    }

    public synchronized boolean removerReplica(String chunkId, String replicaId) throws IOException {
        Entry entry = entries.get(chunkId);
        if (entry == null || !entry.removeReplica(replicaId)) return false;
        gravarAtomico();
        return true;
    }

    /** Forgets a chunk that no replica can return any more (lost in a total recovery). */
    public synchronized boolean remover(String chunkId) throws IOException {
        if (entries.remove(chunkId) == null) return false;
        gravarAtomico();
        return true;
    }

    public synchronized void marcarDuravel(String chunkId) throws IOException {
        Entry entry = require(chunkId);
        if (!"DURAVEL".equals(entry.state())) {
            entry.state("DURAVEL");
            gravarAtomico();
        }
    }

    public synchronized Set<String> copias(String chunkId) { return require(chunkId).replicas(); }
    public synchronized Entry get(String chunkId) { return entries.get(chunkId); }
    public synchronized List<Entry> entries() { return List.copyOf(entries.values()); }
    public synchronized long countState(String state) {
        return entries.values().stream().filter(e -> state.equals(e.state())).count();
    }
    public synchronized long countUnderReplicated() {
        return entries.values().stream().filter(e -> e.replicas().size() < Wire.R).count();
    }

    public synchronized List<Entry> chunksEntre(long lsnDe, long lsnAte) {
        if (lsnDe <= 0 || lsnAte < lsnDe) throw new IllegalArgumentException("invalid LSN range");
        return entries.values().stream().filter(e -> e.lsnTo >= lsnDe && e.lsnFrom <= lsnAte)
                .toList();
    }

    public synchronized Set<String> copiasNaoMortas(String chunkId, ReplicaRegistry registry) {
        Entry entry = require(chunkId);
        Set<String> result = new LinkedHashSet<>();
        for (String id : entry.replicas()) {
            ReplicaRegistry.State state = registry.estado(id);
            if (Boolean.getBoolean("tpf.falha4")
                    ? state == ReplicaRegistry.State.VIVA
                    : state != ReplicaRegistry.State.MORTA) result.add(id);
        }
        return Set.copyOf(result);
    }

    /** Binary manifest: magic, format version, entry count, then six UTF-8/long fields per entry. */
    public synchronized byte[] paraManifesto() throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (DataOutputStream out = new DataOutputStream(bytes)) {
            out.writeInt(MANIFEST_MAGIC);
            out.writeInt(MANIFEST_VERSION);
            out.writeInt(entries.size());
            for (Entry entry : entries.values()) {
                out.writeUTF(entry.chunkId);
                out.writeLong(entry.lsnFrom);
                out.writeLong(entry.lsnTo);
                out.writeLong(entry.size);
                List<String> replicas = entry.replicas().stream().sorted().toList();
                out.writeInt(replicas.size());
                for (String replica : replicas) out.writeUTF(replica);
                out.writeUTF(entry.state());
            }
        }
        return bytes.toByteArray();
    }

    /** Replaces the in-memory catalog with a validated manifest and persists it atomically. */
    public synchronized void deManifesto(byte[] bytes) throws IOException {
        Map<String, Entry> recovered = new LinkedHashMap<>();
        try (DataInputStream in = new DataInputStream(new ByteArrayInputStream(bytes))) {
            if (in.readInt() != MANIFEST_MAGIC || in.readInt() != MANIFEST_VERSION)
                throw new IOException("unsupported catalog manifest");
            int count = in.readInt();
            if (count < 0 || count > 1_000_000) throw new IOException("invalid manifest entry count");
            for (int i = 0; i < count; i++) {
                String id = in.readUTF();
                long from = in.readLong(), to = in.readLong(), size = in.readLong();
                validateEntry(id, from, to, size);
                int replicaCount = in.readInt();
                if (replicaCount < 0 || replicaCount > 10_000) throw new IOException("invalid replica count");
                Set<String> replicas = new LinkedHashSet<>();
                for (int j = 0; j < replicaCount; j++) replicas.add(validateReplicaId(in.readUTF()));
                String state = in.readUTF();
                if (!state.equals("SELADO") && !state.equals("DURAVEL"))
                    throw new IOException("invalid catalog state: " + state);
                if (recovered.put(id, new Entry(id, from, to, size, replicas, state)) != null)
                    throw new IOException("duplicate chunk in manifest: " + id);
            }
            if (in.read() != -1) throw new IOException("trailing bytes in manifest");
        } catch (IllegalArgumentException e) {
            throw new IOException("malformed catalog manifest", e);
        }
        entries.clear();
        entries.putAll(recovered);
        gravarAtomico();
    }

    public synchronized void gravarAtomico() throws IOException {
        StringBuilder content = new StringBuilder();
        for (Entry entry : entries.values()) content.append(entry.line()).append('\n');
        byte[] bytes = content.toString().getBytes(StandardCharsets.UTF_8);
        Path tmp = Files.createTempFile(file.getParent(), file.getFileName().toString(), ".tmp");
        try {
            try (FileChannel channel = FileChannel.open(tmp, StandardOpenOption.WRITE, StandardOpenOption.TRUNCATE_EXISTING)) {
                ByteBuffer buffer = ByteBuffer.wrap(bytes);
                while (buffer.hasRemaining()) channel.write(buffer);
                channel.force(true);
            }
            try { Files.move(tmp, file, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING); }
            catch (AtomicMoveNotSupportedException e) { throw new IOException("atomic move is not supported for " + file, e); }
        } finally {
            Files.deleteIfExists(tmp);
        }
    }

    private Entry require(String id) {
        Entry entry = entries.get(id);
        if (entry == null) throw new IllegalArgumentException("unknown chunk " + id);
        return entry;
    }

    private static void validateEntry(String id, long from, long to, long size) {
        if (id == null || !id.matches("[0-9a-f]{64}") || from <= 0 || to < from || size < 0)
            throw new IllegalArgumentException("invalid catalog entry");
    }

    private static String validateReplicaId(String id) {
        if (id == null || !id.matches("[A-Za-z0-9._-]{1,80}"))
            throw new IllegalArgumentException("invalid replica id");
        return id;
    }

    private void load() throws IOException {
        for (String line : Files.readAllLines(file, StandardCharsets.UTF_8)) {
            if (line.isBlank()) continue;
            String[] fields = line.split(";", -1);
            if (fields.length != 6) throw new IOException("malformed catalog line: " + line);
            try {
                Set<String> replicas = new LinkedHashSet<>();
                if (!fields[4].isBlank())
                    for (String id : fields[4].split(",")) replicas.add(validateReplicaId(id));
                long from = Long.parseLong(fields[1]), to = Long.parseLong(fields[2]), size = Long.parseLong(fields[3]);
                validateEntry(fields[0], from, to, size);
                Entry entry = new Entry(fields[0], from, to, size, replicas, fields[5]);
                if (!entry.state().equals("SELADO") && !entry.state().equals("DURAVEL"))
                    throw new IOException("invalid catalog state: " + entry.state());
                if (entries.put(entry.chunkId, entry) != null)
                    throw new IOException("duplicate catalog entry: " + entry.chunkId);
            } catch (IllegalArgumentException e) {
                throw new IOException("malformed catalog line: " + line, e);
            }
        }
    }
}
