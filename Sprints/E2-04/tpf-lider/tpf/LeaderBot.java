package tpf;

import io.github.cdimascio.dotenv.Dotenv;
import java.io.Closeable;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import net.dv8tion.jda.api.JDABuilder;
import net.dv8tion.jda.api.entities.Member;
import net.dv8tion.jda.api.entities.Message;
import net.dv8tion.jda.api.entities.channel.middleman.MessageChannel;
import net.dv8tion.jda.api.events.guild.GuildReadyEvent;
import net.dv8tion.jda.api.events.interaction.command.SlashCommandInteractionEvent;
import net.dv8tion.jda.api.events.message.MessageReceivedEvent;
import net.dv8tion.jda.api.events.session.ShutdownEvent;
import net.dv8tion.jda.api.hooks.ListenerAdapter;
import net.dv8tion.jda.api.interactions.commands.OptionType;
import net.dv8tion.jda.api.interactions.commands.build.Commands;
import net.dv8tion.jda.api.requests.GatewayIntent;

/**
 * The leader: a Discord bot that archives records.
 *
 * Local and replicated write path (sprint E2-03):
 *
 * /registar, #arquivo message, /rajada
 *   -> registar(autor, canal, texto)       next LSN, append to registos.log + fsync, REGISTO event
 *   -> open chunk                          sealed by size (CHUNK_MAX_BYTES) or by time (SELAGEM_MS)
 *   -> serialize + pad, encrypt            DEK derived from master.key (ChunkCrypto)
 *   -> selados/<chunkId>.bin + .hdr        SELADO event and catalog entry
 *   -> weighted placement + STORE          ACK quorum and replica catalog
 *
 * The reconciler maintains replica copies and manifests; recovery reads chunks from replicas.
 *
 * Threads and locking:
 *
 *   - JDA event thread: slash commands and messages from #arquivo;
 *   - burst thread: the synthetic records of /rajada;
 *   - sealer thread: the SELAGEM_MS timers, the encryption and storage of sealed chunks and
 *     the periodic replica state check (SUSPEITA/MORTA transitions);
 *   - replicator thread: placement, STORE and the ACK_TIMEOUT_MS waits, so they never delay sealing.
 *
 * A single lock (this object's monitor) protects nextLsn, the append to
 * registos.log and the open chunk, so LSN order, log order and chunk order are
 * always the same. Encrypting and writing a sealed chunk happens on the sealer thread,
 * outside the lock, so sealing never delays the fsync of the next records.
 */
public class LeaderBot extends ListenerAdapter implements Closeable {

    /** The only channel whose messages are archived and where commands are accepted. */
    static final String ARCHIVE_CHANNEL = "arquivo";
    /** Discord role required by the administration commands. */
    static final String ADMIN_ROLE = "admin-arquivo";

    // Files and folders inside the leader's data folder (-Dtpf.pasta, current directory by default).
    static final String MASTER_KEY_FILE = "master.key";
    static final String LOG_FILE = "registos.log";
    static final String EVENTS_FILE = "eventos-lider.txt";
    static final String SEALED_DIR = "selados";
    static final String CATALOG_FILE = "catalogo.txt";

    /**
     * Length of each synthetic /rajada text. With about 440 bytes per serialized
     * record, a 64 KB chunk holds roughly 148 records, so /rajada 500 0 fills
     * several chunks by size, as the acceptance criteria require.
     */
    static final int BURST_TEXT_CHARS = 400;
    /** Upper bound for /rajada <n>, to protect the leader from a typo. */
    static final int MAX_BURST_RECORDS = 100_000;
    /** Upper bound for /rajada <intervaloMs>. */
    static final int MAX_BURST_INTERVAL_MS = 60_000;

    private final ChunkCrypto crypto;
    private final EventLog events;
    private final SealedStore sealedStore;
    private RegistoLog registoLog;
    private final Path dataDir;
    private final Catalog catalog;
    private final ReplicaRegistry replicaRegistry;
    private final Recovery recovery;
    private final boolean recoverOnStartup;
    private final Map<String, PendingChunk> pendingChunks = new ConcurrentHashMap<>();
    private final Map<String, CompletableFuture<Wire.Data>> pendingFetches = new ConcurrentHashMap<>();
    private final Map<String, CompletableFuture<Wire.Posse>> pendingPossessions = new ConcurrentHashMap<>();
    private final ConcurrentLinkedQueue<ReceivedManifest> receivedManifests = new ConcurrentLinkedQueue<>();
    private final ConcurrentLinkedQueue<Wire.Inventario> receivedInventories = new ConcurrentLinkedQueue<>();
    private final Set<String> returnedReplicas = ConcurrentHashMap.newKeySet();
    private volatile PubSubHub hub;
    /** Single thread: seal timers + encryption/storage of sealed chunks, in sealing order. */
    private final ScheduledThreadPoolExecutor sealer;
    /** Single thread: replicates the sealed chunks, in sealing order, and retries a failed replication. */
    private final ScheduledThreadPoolExecutor replicator;
    /** Single thread: runs one /rajada at a time, so bursts never interleave. */
    private final ExecutorService burstRunner;
    private volatile Reconciler reconciler;
    private final SecureRandom random = new SecureRandom();
    private final Path manifestoVersionFile;
    private volatile long manifestVersion;
    private volatile long lastManifestPublishedAt;
    private volatile byte[] lastManifestPublished;
    private volatile boolean collectingManifests;
    private volatile boolean recoveryInitializing;
    private volatile boolean collectingInventories;
    private final ConcurrentHashMap<String, List<Challenge>> challenges = new ConcurrentHashMap<>();
    private final Set<String> usedChallenges = ConcurrentHashMap.newKeySet();
    private final ThreadLocal<List<String>> recoveryReplicaUse = ThreadLocal.withInitial(ArrayList::new);
    private final ThreadLocal<List<String>> recoveryIntegrityFailures = ThreadLocal.withInitial(ArrayList::new);

    // ---- State guarded by 'this' --------------------------------------------------
    /** LSN that the next accepted record will get. */
    private long nextLsn;
    /** Records waiting to be sealed, in LSN order (the "chunk aberto"). */
    private final List<Registo> chunkAberto = new ArrayList<>();
    /** Serialized size of the open chunk (header + records, without padding). */
    private int chunkAbertoBytes = Chunk.HEADER_BYTES;
    /** Incremented every time a chunk is sealed; lets a late timer notice its chunk is gone. */
    private long chunkGeneration;
    /** The SELAGEM_MS timer of the open chunk, if it has any record. */
    private ScheduledFuture<?> sealTimer;
    private boolean closed;

    private record ReceivedManifest(String replica, Wire.Manifesto manifesto) { }
    private record Challenge(String chunkId, long start, int length, byte[] nonce, String expected) { }

    private static final class PendingChunk {
        final ChunkCrypto.Sealed sealed;
        final Set<String> attempted = ConcurrentHashMap.newKeySet();
        final Set<String> delivered = ConcurrentHashMap.newKeySet();
        final Set<String> confirmed = ConcurrentHashMap.newKeySet();
        final AtomicBoolean replicationInProgress = new AtomicBoolean();
        final AtomicBoolean finalized = new AtomicBoolean();
        volatile boolean durable;
        PendingChunk(ChunkCrypto.Sealed sealed) { this.sealed = sealed; }
    }

    // =================================================================== startup

    public static void main(String[] args) throws IOException {
        String token = discordToken();
        Path dataDir = Path.of(System.getProperty("tpf.pasta", "."));

        // Open the local state before connecting to Discord: if master.key or registos.log
        // are invalid, the leader refuses to start without accepting a single command.
        LeaderBot bot;
        try {
            bot = new LeaderBot(dataDir);
        } catch (IllegalStateException e) {
            System.err.println("[leader] " + e.getMessage());
            throw e;
        }

        try {
            bot.startHub();
            if (bot.recoverOnStartup) {
                bot.recovery.recuperarTudo();
                bot.startReconciler();
            }
        } catch (IOException e) {
            bot.close();
            throw e;
        } catch (InterruptedException e) {
            bot.close();
            Thread.currentThread().interrupt();
            throw new IOException("total recovery failed", e);
        } catch (GeneralSecurityException e) {
            bot.close();
            throw new IOException("total recovery failed", e);
        }

        JDABuilder.createDefault(token)
                .enableIntents(GatewayIntent.MESSAGE_CONTENT)   // needed to read the messages of #arquivo
                .addEventListeners(bot)
                .build();
    }

    /** Reads the bot token from .env (current directory) or from the environment. */
    private static String discordToken() {
        String token = Dotenv.configure().ignoreIfMissing().load().get("DISCORD_BOT_TOKEN");
        if (token == null || token.isBlank()) {
            throw new IllegalStateException("DISCORD_BOT_TOKEN is not defined (.env file or environment variable)");
        }
        return token;
    }

    /**
     * Opens (or creates) the leader's local state in dataDir: the master key,
     * the event log, the sealed chunks and registos.log. Package-private so that
     * the tests can run the whole write path without Discord.
     */
    LeaderBot(Path dataDir) throws IOException {
        Files.createDirectories(dataDir);
        this.dataDir = dataDir.toAbsolutePath().normalize();
        // Total recovery: the leader lost its disk and starts with only master.key and replicas.txt.
        this.recoverOnStartup = Files.exists(dataDir.resolve(MASTER_KEY_FILE))
                && Files.exists(dataDir.resolve(PubSubHub.REPLICAS_FILE))
                && !Files.exists(dataDir.resolve(CATALOG_FILE));
        this.recoveryInitializing = recoverOnStartup;
        this.crypto = new ChunkCrypto(MasterKey.loadOrCreate(dataDir.resolve(MASTER_KEY_FILE)), Wire.KEY_VERSION);
        this.events = new EventLog(dataDir.resolve(EVENTS_FILE));
        this.catalog = new Catalog(dataDir.resolve(CATALOG_FILE));
        // catalogo.txt exists from the first start on, so restarting before the first chunk is
        // sealed is a normal start and is never mistaken for a lost disk.
        if (!recoverOnStartup && !Files.exists(dataDir.resolve(CATALOG_FILE))) catalog.gravarAtomico();
        this.manifestoVersionFile = dataDir.resolve("manifesto.version");
        this.manifestVersion = readManifestVersion();
        this.replicaRegistry = new ReplicaRegistry((id, before, after) -> {
            // SUSPEITA and MORTA are events of the specification; other transitions keep ESTADO.
            if (after == ReplicaRegistry.State.SUSPEITA || after == ReplicaRegistry.State.MORTA)
                events.log(after.name(), id);
            else events.log("ESTADO", id + " " + before + " -> " + after);
        });
        this.recovery = new Recovery(this);
        this.sealedStore = new SealedStore(dataDir.resolve(SEALED_DIR));
        sealedStore.deleteLeftoverTempFiles();
        loadChallenges();

        this.sealer = new ScheduledThreadPoolExecutor(1, daemonThreads("tpf-sealer"));
        sealer.setExecuteExistingDelayedTasksAfterShutdownPolicy(false);   // close() drops pending timers
        this.replicator = new ScheduledThreadPoolExecutor(1, daemonThreads("tpf-replicador"));
        this.burstRunner = Executors.newSingleThreadExecutor(daemonThreads("tpf-rajada"));

        // Records that are in registos.log but in no sealed chunk (the leader stopped before
        // their chunk was sealed) go back to the open chunk, so they are not left unsealed forever.
        NavigableMap<Long, Long> sealed;
        List<Registo> unsealed = new ArrayList<>();
        try {
            sealed = sealedLsnRanges();
            // The catalog lists sealed chunks too. After a total recovery selados/ is empty, and
            // without this every recovered record would be sealed a second time.
            for (Catalog.Entry entry : catalog.entries()) sealed.merge(entry.lsnFrom, entry.lsnTo, Math::max);
            this.registoLog = RegistoLog.open(dataDir.resolve(LOG_FILE), registo -> {
                if (!isCovered(sealed, registo.lsn)) {
                    unsealed.add(registo);
                }
            });
        } catch (IOException | RuntimeException e) {
            // Startup refused (e.g. corrupted registos.log): release what was already opened.
            sealer.shutdownNow();
            replicator.shutdownNow();
            burstRunner.shutdownNow();
            events.close();
            throw e;
        }

        synchronized (this) {
            nextLsn = registoLog.lastLsn() + 1;   // continue the numbering: no repeated or skipped LSNs
            for (Registo registo : unsealed) {
                addToOpenChunk(registo);
            }
        }

        System.out.printf("[leader] data folder %s | next LSN %d | %d sealed chunk(s) | %d unsealed record(s) re-queued%n",
                dataDir.toAbsolutePath().normalize(), registoLog.lastLsn() + 1, sealed.size(), unsealed.size());
        System.out.printf("[leader] CHUNK_MAX_BYTES=%d PAD_BYTES=%d SELAGEM_MS=%d%n",
                Wire.CHUNK_MAX_BYTES, Wire.PAD_BYTES, Wire.SELAGEM_MS);
    }

    /**
     * LSN ranges (first -> last) of the chunks already in selados/, found by
     * opening each of them. This also re-queues records not represented by a
     * successfully stored sealed chunk after a leader restart.
     */
    private NavigableMap<Long, Long> sealedLsnRanges() throws IOException {
        NavigableMap<Long, Long> ranges = new TreeMap<>();
        for (String chunkId : sealedStore.ids()) {
            try {
                Chunk chunk = Chunk.ler(crypto.open(sealedStore.read(chunkId)));
                ranges.put(chunk.firstLsn(), chunk.lastLsn());
            } catch (IOException | GeneralSecurityException | IllegalArgumentException e) {
                events.log(EventLog.ERRO, "chunk=" + chunkId + " cannot be opened at startup: " + e.getMessage());
            }
        }
        return ranges;
    }

    private static boolean isCovered(NavigableMap<Long, Long> ranges, long lsn) {
        Map.Entry<Long, Long> range = ranges.floorEntry(lsn);
        return range != null && lsn <= range.getValue();
    }

    private void startHub() throws IOException {
        // The hub reports "<EVENTO> <detalhe>" (LIGADO, DESLIGADO, REGISTO_REPLICA, ERRO, ...): keep the event name.
        PubSubHub server = new PubSubHub(Wire.DEFAULT_PORT, dataDir, this::onReplicaMessage, text -> {
            int space = text.indexOf(' ');
            events.log(space < 0 ? text : text.substring(0, space), space < 0 ? "" : text.substring(space + 1));
        });
        for (String id : server.registeredIds().keySet()) replicaRegistry.registerKnown(id);
        server.start();
        hub = server;
        if (!recoverOnStartup) startReconciler();
        // Every VIVA -> SUSPEITA -> MORTA transition is logged when it happens, not only at the next /estado.
        long period = Math.max(1, Wire.PERIODO_HB_MS / 4);
        sealer.scheduleAtFixedRate(() -> replicaRegistry.atualizarEstados(System.currentTimeMillis()),
                period, period, TimeUnit.MILLISECONDS);
    }

    private synchronized void startReconciler() {
        if (reconciler == null) reconciler = new Reconciler(this);
    }

    private void onReplicaMessage(PubSubHub.Inbound inbound) {
        try {
            String[] f = Wire.fields(inbound.message());
            if (f.length == 0) return;
            switch (f[0]) {
                case "HB" -> {
                    Wire.Hb hb = Wire.Hb.decode(inbound.message());
                    if (!inbound.replicaId().equals(hb.replica())) {
                        events.log(EventLog.ERRO, "HB rejeitado id=" + inbound.replicaId()); return;
                    }
                    boolean wasDead = replicaRegistry.snapshots().stream()
                            .anyMatch(replica -> replica.id.equals(hb.replica()) && replica.lastHeartbeat > 0
                                    && replica.state == ReplicaRegistry.State.MORTA);
                    replicaRegistry.onHeartbeat(hb);
                    if (wasDead) returnedReplicas.add(hb.replica());
                }
                case "INVENTARIO" -> {
                    Wire.Inventario inventory = Wire.Inventario.decode(inbound.message());
                    if (!inbound.replicaId().equals(inventory.replica()))
                        events.log(EventLog.ERRO, "INVENTARIO rejeitado id=" + inbound.replicaId());
                    else {
                        receivedInventories.add(inventory);
                        for (ReplicaRegistry.Snapshot replica : replicaRegistry.snapshots()) {
                            if (replica.id.equals(inventory.replica()) && replica.lastHeartbeat > 0
                                    && replica.state == ReplicaRegistry.State.MORTA)
                                returnedReplicas.add(inventory.replica());
                        }
                        if (!recoveryInitializing && !collectingInventories)
                            onInventario(inbound.replicaId(), inventory.chunkIds());
                    }
                }
                case "ACK" -> receiveAck(inbound.replicaId(), f);
                case "DATA" -> {
                    Wire.Data data = Wire.Data.decode(inbound.message());
                    if (!inbound.replicaId().equals(data.replica())) {
                        events.log(EventLog.ERRO, "DATA rejeitado id=" + inbound.replicaId());
                    } else {
                        CompletableFuture<Wire.Data> pending = pendingFetches.get(data.pedido());
                        if (pending != null) pending.complete(data);
                    }
                }
                case "POSSE" -> {
                    Wire.Posse proof = Wire.Posse.decode(inbound.message());
                    if (!inbound.replicaId().equals(proof.replica())) {
                        events.log(EventLog.ERRO, "POSSE rejeitada id=" + inbound.replicaId());
                    } else {
                        CompletableFuture<Wire.Posse> pending = pendingPossessions.get(proof.pedido());
                        if (pending != null) pending.complete(proof);
                    }
                }
                case "MANIFESTO" -> {
                    Wire.Manifesto manifesto = Wire.Manifesto.decode(inbound.message());
                    if (collectingManifests) receivedManifests.add(new ReceivedManifest(inbound.replicaId(), manifesto));
                }
                default -> events.log(EventLog.ERRO, "mensagem de réplica desconhecida: " + f[0]);
            }
        } catch (RuntimeException | IOException e) {
            events.log(EventLog.ERRO, "mensagem de réplica inválida de " + inbound.replicaId() + ": " + e.getMessage());
        }
    }

    private void receiveAck(String authenticatedId, String[] f) throws IOException {
        if (f.length != 4) { events.log("ACK-REJEITADO", "formato id=" + authenticatedId); return; }
        String claimedId = f[1], chunkId = f[2], hash = f[3];
        PendingChunk pending = pendingChunks.get(chunkId);
        String reason = null;
        if (!claimedId.equals(authenticatedId)) reason = "id autenticado difere";
        else if (!hash.equals(chunkId)) reason = "hash difere do chunkId";
        else if (pending == null) reason = "chunk sem STORE pendente";
        if (reason != null) { events.log("ACK-REJEITADO", chunkId + " " + claimedId + " " + reason); return; }

        synchronized (pending) {
            if (!pending.delivered.contains(authenticatedId)) {
                events.log("ACK-REJEITADO", chunkId + " " + claimedId + " STORE não enviado a esta réplica");
                return;
            }
            if (pending.confirmed.contains(authenticatedId)) return;
            int durableAcks = Math.max(Wire.W_MIN, Wire.R / 2 + 1);
            boolean becomesDurable = !pending.durable && pending.confirmed.size() + 1 >= durableAcks;
            catalog.confirmar(chunkId, authenticatedId);
            if (becomesDurable) catalog.marcarDuravel(chunkId);
            replicaRegistry.confirmarReserva(chunkId, authenticatedId, pending.sealed.ciphertext.length);
            pending.confirmed.add(authenticatedId);
            events.log("ACK", chunkId + " " + authenticatedId);
            if (becomesDurable) {
                pending.durable = true;
                events.log("DURAVEL", chunkId);
            }
            pending.notifyAll();
        }
        if (pending.confirmed.size() >= Wire.R) finishPending(pending);
        scheduleManifestPublication();
    }

    void reconcileRound() {
        try {
            repairUnderReplicated();
            removeExcess();
            cleanupSatisfiedPending();
            challengePossession();
            publishManifestoIfNeeded();
        } catch (Exception e) {
            events.log(EventLog.ERRO, "reconciliation round failed: " + e.getMessage());
        }
    }

    private void scheduleManifestPublication() {
        try {
            replicator.execute(() -> {
                try {
                    publishManifestoIfNeeded();
                } catch (IOException | GeneralSecurityException e) {
                    events.log(EventLog.ERRO, "manifest publication failed: " + e.getMessage());
                }
            });
        } catch (RejectedExecutionException shuttingDown) {
            // Shutdown leaves the durable catalog for the next leader startup.
        }
    }

    private void onInventario(String replicaId, List<String> chunkIds) {
        boolean previouslyMarkedDead = returnedReplicas.remove(replicaId);
        boolean hadHeartbeat = replicaRegistry.snapshots().stream()
                .anyMatch(replica -> replica.id.equals(replicaId) && replica.lastHeartbeat > 0);
        if (previouslyMarkedDead || (hadHeartbeat && replicaRegistry.estado(replicaId) == ReplicaRegistry.State.MORTA))
            events.log("REGRESSO", replicaId);
        Set<String> known = new HashSet<>();
        for (Catalog.Entry entry : catalog.entries()) known.add(entry.chunkId);
        boolean changed = false;
        for (String id : chunkIds) {
            if (known.contains(id)) {
                try {
                    if (catalog.adicionarReplica(id, replicaId)) {
                        changed = true;
                        events.log("INVENTARIO", id + " " + replicaId);
                    }
                } catch (IOException e) {
                    events.log(EventLog.ERRO, "inventory update failed: " + e.getMessage());
                }
            } else {
                PubSubHub server = hub;
                if (server != null) server.publish(Wire.topicReplica(replicaId), new Wire.Delete(id).encode());
            }
        }
        if (changed) scheduleManifestPublication();
    }

    private void repairUnderReplicated() throws Exception {
        List<Catalog.Entry> underReplicated = catalog.entries().stream()
                .filter(entry -> catalog.copiasNaoMortas(entry.chunkId, replicaRegistry).size() < Wire.R)
                .sorted(java.util.Comparator.comparingInt(entry ->
                        catalog.copiasNaoMortas(entry.chunkId, replicaRegistry).size()))
                .toList();
        int repairsAttempted = 0;
        for (Catalog.Entry entry : underReplicated) {
            if (repairsAttempted >= Wire.REPARACOES_POR_RONDA) break;
            Set<String> live = catalog.copiasNaoMortas(entry.chunkId, replicaRegistry);
            if (live.size() >= Wire.R) continue;
            repairsAttempted++;
            events.log("SUBREPLICADO", entry.chunkId + " " + live.size() + "/" + Wire.R);
            ChunkCrypto.Sealed sealed = null;
            String origin = "selados";
            try {
                sealed = sealedStore.read(entry.chunkId);
                crypto.open(sealed);
            } catch (IOException localMissing) {
                events.log(EventLog.ERRO, "local chunk unavailable for " + entry.chunkId
                        + "; fetching a replica: " + localMissing.getMessage());
            } catch (GeneralSecurityException localCorrupt) {
                events.log("INTEGRIDADE", entry.chunkId + " selados");
                sealed = null;
            }
            if (sealed == null) {
                FetchedChunk fetched = fetchChunk(entry.chunkId, entry.replicas(), true);
                if (fetched == null) {
                    events.log(EventLog.ERRO, "cannot repair chunk " + entry.chunkId + ": no readable replica");
                    continue;
                }
                sealed = fetched.sealed();
                origin = fetched.replica();
                // fetchChunk already checked it; the bytes are never sent on without a matching hash.
                if (!ChunkCrypto.sha256Hex(sealed.ciphertext).equals(entry.chunkId)) {
                    events.log("INTEGRIDADE", entry.chunkId + " " + origin);
                    continue;
                }
            }
            // REPARACAO;<chunkId>;<origem>;<destino> is logged for each STORE sent (see replicateEntry).
            replicateEntry(entry, sealed, origin);
        }
    }

    private void removeExcess() {
        PubSubHub server = hub;
        if (server == null) return;
        for (Catalog.Entry entry : catalog.entries()) {
            Set<String> copies = catalog.copiasNaoMortas(entry.chunkId, replicaRegistry);
            if (copies.size() <= Wire.R) continue;
            events.log("EXCESSO", entry.chunkId + " " + copies.size() + "/" + Wire.R);
            Map<String, ReplicaRegistry.Snapshot> snapshots = new java.util.HashMap<>();
            for (ReplicaRegistry.Snapshot snapshot : replicaRegistry.snapshots()) snapshots.put(snapshot.id, snapshot);
            List<String> remove = replicasToRemove(copies, Wire.R, snapshots);
            for (String replica : remove) {
                if (server.publish(Wire.topicReplica(replica), new Wire.Delete(entry.chunkId).encode()) == 0) continue;
                try {
                    catalog.removerReplica(entry.chunkId, replica);
                    removePendingCopy(entry.chunkId, replica);
                    replicaRegistry.onDelete(replica, entry.size);
                    events.log("REMOVIDO", entry.chunkId + " " + replica);
                } catch (IOException e) {
                    events.log(EventLog.ERRO, "catalog delete failed: " + e.getMessage());
                }
            }
        }
    }

    static List<String> replicasToRemove(Set<String> liveCopies, int target,
                                         Map<String, ReplicaRegistry.Snapshot> snapshots) {
        int excess = liveCopies.size() - target;
        if (excess <= 0) return List.of();
        return liveCopies.stream()
                .sorted(java.util.Comparator.comparingLong(id -> snapshots.containsKey(id)
                        ? snapshots.get(id).free() : Long.MAX_VALUE))
                .limit(excess).toList();
    }

    private void cleanupSatisfiedPending() {
        for (Map.Entry<String, PendingChunk> entry : pendingChunks.entrySet()) {
            PendingChunk pending = entry.getValue();
            if (!pending.replicationInProgress.compareAndSet(false, true)) continue;
            try {
                Set<String> liveCopies = catalog.copiasNaoMortas(entry.getKey(), replicaRegistry);
                if (liveCopies.size() < Wire.R) continue;
                synchronized (pending) {
                    pending.confirmed.clear();
                    pending.confirmed.addAll(liveCopies);
                }
                finishPending(pending);
            } finally {
                pending.replicationInProgress.set(false);
            }
        }
    }

    private void challengePossession() throws Exception {
        List<Challenge> candidates = challenges.values().stream().flatMap(List::stream).toList();
        if (candidates.isEmpty()) return;
        Challenge challenge = candidates.get(random.nextInt(candidates.size()));
        Catalog.Entry entry = catalog.get(challenge.chunkId());
        if (entry == null) return;
        List<String> replicas = entry.replicas().stream()
                .filter(id -> replicaRegistry.estado(id) != ReplicaRegistry.State.MORTA).toList();
        if (replicas.isEmpty()) return;
        String replica = replicas.get(random.nextInt(replicas.size()));
        List<Challenge> remaining = new ArrayList<>(challenges.getOrDefault(challenge.chunkId(), List.of()));
        remaining.remove(challenge);
        challenges.put(challenge.chunkId(), List.copyOf(remaining));
        usedChallenges.add(challenge.chunkId() + ";" + Wire.b64(challenge.nonce()));
        persistChallenges();
        String requestId = UUID.randomUUID().toString();
        CompletableFuture<Wire.Posse> response = new CompletableFuture<>();
        pendingPossessions.put(requestId, response);
        PubSubHub server = hub;
        boolean sent = server != null && server.publish(Wire.topicReplica(replica),
                new Wire.PossePedido(requestId, challenge.chunkId(), challenge.start(), challenge.length(),
                        Wire.b64(challenge.nonce())).encode()) > 0;
        try {
            Wire.Posse proof = sent ? response.get(Wire.ACK_TIMEOUT_MS, TimeUnit.MILLISECONDS) : null;
            if (proof == null || !proof.hash().equals(challenge.expected())) {
                catalog.removerReplica(challenge.chunkId(), replica);
                removePendingCopy(challenge.chunkId(), replica);
                events.log("POSSE_FALHOU", challenge.chunkId + " " + replica);
            }
        } catch (TimeoutException e) {
            catalog.removerReplica(challenge.chunkId(), replica);
            removePendingCopy(challenge.chunkId(), replica);
            events.log("POSSE_FALHOU", challenge.chunkId + " " + replica);
        } finally {
            pendingPossessions.remove(requestId);
        }
    }

    private void removePendingCopy(String chunkId, String replica) {
        PendingChunk pending = pendingChunks.get(chunkId);
        if (pending == null) return;
        pending.confirmed.remove(replica);
        pending.delivered.remove(replica);
        pending.attempted.remove(replica);
    }

    private synchronized void publishManifestoIfNeeded() throws IOException, GeneralSecurityException {
        PubSubHub server = hub;
        if (server == null) return;
        byte[] catalogBytes = catalog.paraManifesto();
        boolean changed = !java.util.Arrays.equals(catalogBytes, lastManifestPublished);
        long now = System.currentTimeMillis();
        if (!changed && now - lastManifestPublishedAt < Wire.MANIFESTO_MS) return;
        ChunkCrypto.Sealed sealed = crypto.seal(catalogBytes);
        long nextVersion = Math.addExact(manifestVersion, 1);
        Wire.Manifesto manifesto = new Wire.Manifesto(nextVersion, sealed.id, sealed.keyVersion,
                Wire.b64(sealed.salt), Wire.b64(sealed.nonce), Wire.b64(sealed.ciphertext));
        persistManifestVersion(nextVersion);
        for (ReplicaRegistry.Snapshot replica : replicaRegistry.snapshots()) {
            if (replica.state != ReplicaRegistry.State.MORTA)
                server.publish(Wire.topicReplica(replica.id), manifesto.encode());
        }
        manifestVersion = nextVersion;
        lastManifestPublished = catalogBytes;
        lastManifestPublishedAt = now;
        events.log("MANIFESTO", Long.toString(nextVersion));
    }

    /** A chunk read from a replica and verified, with the replica that returned it. */
    private record FetchedChunk(String replica, ChunkCrypto.Sealed sealed) { }

    /** Lowest response time of the last heartbeats first; the most recent heartbeat breaks ties. */
    static java.util.Comparator<String> fastestFirst(Map<String, ReplicaRegistry.Snapshot> snapshots) {
        return java.util.Comparator.<String>comparingLong(id -> snapshots.get(id).responseTimeMs)
                .thenComparingLong(id -> -snapshots.get(id).lastHeartbeat);
    }

    /**
     * pedirChunk: sends FETCH to the non-MORTA replicas that hold the chunk, the one with the lowest
     * heartbeat response time first, until one returns bytes whose SHA-256 is the chunkId (checked
     * before decrypting) and, with authenticate, whose GCM tag verifies. A wrong copy logs
     * INTEGRIDADE; no answer within ACK_TIMEOUT_MS just moves on. Null when no replica succeeds.
     */
    private FetchedChunk fetchChunk(String chunkId, Set<String> replicaIds, boolean authenticate)
            throws InterruptedException, GeneralSecurityException {
        Map<String, ReplicaRegistry.Snapshot> snapshots = new java.util.HashMap<>();
        for (ReplicaRegistry.Snapshot snapshot : replicaRegistry.snapshots()) snapshots.put(snapshot.id, snapshot);
        List<String> ordered = replicaIds.stream()
                .filter(id -> snapshots.containsKey(id) && snapshots.get(id).state != ReplicaRegistry.State.MORTA)
                .sorted(fastestFirst(snapshots))
                .toList();
        for (String replica : ordered) {
            String requestId = UUID.randomUUID().toString();
            CompletableFuture<Wire.Data> response = new CompletableFuture<>();
            pendingFetches.put(requestId, response);
            try {
                PubSubHub server = hub;
                if (server == null || server.publish(Wire.topicReplica(replica),
                        new Wire.Fetch(requestId, chunkId).encode()) == 0) continue;
                Wire.Data data = response.get(Wire.ACK_TIMEOUT_MS, TimeUnit.MILLISECONDS);
                if (!data.chunkId().equals(chunkId) || !data.pedido().equals(requestId)) {
                    events.log(EventLog.ERRO, "FETCH response does not match request " + requestId);
                    continue;
                }
                byte[] ciphertext;
                ChunkCrypto.Sealed sealed;
                try {
                    ciphertext = Wire.unb64(data.dados());
                    sealed = new ChunkCrypto.Sealed(chunkId, data.versaoChave(), Wire.unb64(data.salt()),
                            Wire.unb64(data.nonce()), ciphertext);
                } catch (IllegalArgumentException badBase64) {
                    events.log("INTEGRIDADE", chunkId + " " + replica);
                    recoveryIntegrityFailures.get().add(chunkId + "@" + replica);
                    continue;
                }
                if (!ChunkCrypto.sha256Hex(ciphertext).equals(chunkId)) {
                    events.log("INTEGRIDADE", chunkId + " " + replica);
                    recoveryIntegrityFailures.get().add(chunkId + "@" + replica);
                    continue;
                }
                if (authenticate) {
                    try {
                        crypto.open(sealed);
                    } catch (GeneralSecurityException e) {
                        events.log("INTEGRIDADE", chunkId + " " + replica);
                        recoveryIntegrityFailures.get().add(chunkId + "@" + replica);
                        continue;
                    }
                }
                recoveryReplicaUse.get().add(replica);
                return new FetchedChunk(replica, sealed);
            } catch (TimeoutException | java.util.concurrent.ExecutionException noAnswer) {
                // Try another live copy when this replica does not answer.
            } finally {
                pendingFetches.remove(requestId);
            }
        }
        return null;
    }

    List<Registo> recoverRange(long lsnDe, long lsnAte) throws Exception {
        recoveryReplicaUse.get().clear();
        recoveryIntegrityFailures.get().clear();
        List<Registo> recovered = new ArrayList<>();
        for (Catalog.Entry entry : catalog.chunksEntre(lsnDe, lsnAte)) {
            FetchedChunk fetched = fetchChunk(entry.chunkId, entry.replicas(), true);
            if (fetched == null) {
                events.log("ERRO", "no valid replica for chunk " + entry.chunkId);
                continue;
            }
            try {
                Chunk chunk = Chunk.ler(crypto.open(fetched.sealed()));
                chunk.registos.stream().filter(r -> r.lsn >= lsnDe && r.lsn <= lsnAte).forEach(recovered::add);
            } catch (GeneralSecurityException | IllegalArgumentException e) {
                events.log("INTEGRIDADE", entry.chunkId + " GCM");
            }
        }
        recovered.sort(java.util.Comparator.comparingLong(r -> r.lsn));
        List<String> missing = new ArrayList<>();
        long expected = lsnDe;
        for (Registo record : recovered) {
            if (record.lsn > expected) missing.add(formatLsnRange(expected, record.lsn - 1));
            if (record.lsn >= expected) expected = record.lsn + 1;
        }
        if (expected <= lsnAte) missing.add(formatLsnRange(expected, lsnAte));
        if (!missing.isEmpty()) throw new IOException("LSN em falta: " + String.join(", ", missing));
        return List.copyOf(recovered);
    }

    private static String formatLsnRange(long from, long to) {
        return from == to ? Long.toString(from) : from + "-" + to;
    }

    String recoverySummary() {
        List<String> used = recoveryReplicaUse.get().stream().distinct().toList();
        List<String> failures = recoveryIntegrityFailures.get().stream().distinct().toList();
        return "Réplicas usadas: " + (used.isEmpty() ? "nenhuma" : String.join(", ", used))
                + " · falhas de integridade: " + (failures.isEmpty() ? "nenhuma" : String.join(", ", failures));
    }

    void recoverEverything() throws IOException, GeneralSecurityException, InterruptedException {
        try {
            recoverEverythingImpl();
        } catch (IOException | GeneralSecurityException | InterruptedException | RuntimeException e) {
            if (recoverOnStartup) {
                // Without catalogo.txt the next start tries the total recovery again.
                try {
                    Files.deleteIfExists(dataDir.resolve(CATALOG_FILE));
                } catch (IOException cleanupFailure) {
                    e.addSuppressed(cleanupFailure);
                }
            }
            throw e;
        }
    }

    /** The recovered records, sorted by LSN and without repeats, and the LSN ranges missing between them. */
    record RecoveredLog(List<Registo> records, NavigableMap<Long, Long> lost) { }

    /**
     * Sorts the records read from the chunks by LSN, keeps one line per LSN (a record in two
     * chunks appears once) and lists the ranges missing before the last recovered LSN: the
     * records of chunks that no replica could return.
     */
    static RecoveredLog assembleRecoveredLog(List<Registo> recovered) {
        List<Registo> sorted = new ArrayList<>(recovered);
        sorted.sort(java.util.Comparator.comparingLong(record -> record.lsn));
        List<Registo> unique = new ArrayList<>();
        NavigableMap<Long, Long> lost = new TreeMap<>();
        long expected = 1;
        for (Registo record : sorted) {
            if (record.lsn < expected) continue;                          // already taken from another chunk
            if (record.lsn > expected) lost.put(expected, record.lsn - 1);
            unique.add(record);
            expected = record.lsn + 1;
        }
        return new RecoveredLog(List.copyOf(unique), lost);
    }

    private void recoverEverythingImpl() throws IOException, GeneralSecurityException, InterruptedException {
        PubSubHub server = hub;
        if (server == null) throw new IOException("replica hub is unavailable");

        // 1-2. Ask every replica for its manifest and collect the answers for ESPERA_MANIFESTO_MS.
        // A replica that connects meanwhile also sends its manifest right after authenticating.
        receivedManifests.clear();
        collectingManifests = true;
        try {
            server.publish(Wire.TOPICO_CTL, new Wire.ManifestoPedido(UUID.randomUUID().toString()).encode());
            Thread.sleep(Wire.ESPERA_MANIFESTO_MS);
        } finally {
            collectingManifests = false;
        }
        Set<String> connected = server.authenticatedIds();
        List<String> absent = server.registeredIds().keySet().stream()
                .filter(id -> !connected.contains(id)).sorted().toList();
        if (!absent.isEmpty()) {
            // A replica reconnects with exponential backoff up to BACKOFF_MAX_MS, which may exceed the
            // wait: its manifest and inventory are then missing (see -Dtpf.esperaManifesto in the README).
            events.log(EventLog.ERRO, "total recovery: " + absent + " did not connect within ESPERA_MANIFESTO_MS="
                    + Wire.ESPERA_MANIFESTO_MS + " ms (replicas retry every " + Wire.BACKOFF_MAX_MS + " ms at most)");
        }

        // 3. Accept the highest version that authenticates; old, tampered and forged ones are ignored.
        ReceivedManifest selected = null;
        byte[] manifestPlaintext = null;
        for (ReceivedManifest candidate : receivedManifests) {
            Wire.Manifesto m = candidate.manifesto();
            try {
                byte[] ciphertext = Wire.unb64(m.dados());
                if (!ChunkCrypto.sha256Hex(ciphertext).equals(m.chunkId())) {
                    events.log("INTEGRIDADE", "manifesto " + candidate.replica());
                    continue;
                }
                byte[] plaintext = crypto.open(new ChunkCrypto.Sealed(m.chunkId(), m.versaoChave(),
                        Wire.unb64(m.salt()), Wire.unb64(m.nonce()), ciphertext));
                if (selected == null || m.versao() > selected.manifesto().versao()) {
                    selected = candidate;
                    manifestPlaintext = plaintext;
                    if (Boolean.getBoolean("tpf.falha5")) break;
                }
            } catch (GeneralSecurityException | IllegalArgumentException e) {
                events.log("MANIFESTO_IGNORADO", candidate.replica() + " v" + m.versao()
                        + " " + e.getMessage());
            }
        }
        if (selected != null && manifestPlaintext != null) {
            // 4. Rebuild the catalog; the next version published is above the one recovered.
            catalog.deManifesto(manifestPlaintext);
            manifestVersion = Math.max(manifestVersion, selected.manifesto().versao());
            persistManifestVersion(manifestVersion);
        } else if (receivedManifests.isEmpty() && absent.isEmpty()) {
            // Every registered replica answered and none holds a manifest: the lost leader never
            // published one, so no chunk was ever catalogued and there is nothing to recover.
            events.log(EventLog.ERRO, "total recovery: no replica holds a manifest; starting with an empty catalog");
            catalog.gravarAtomico();
        } else {
            throw new IOException("no authentic manifest received");
        }

        // Inventories add the copies made after that manifest version and delete unknown chunks.
        receivedInventories.clear();
        String inventoryRequest = UUID.randomUUID().toString();
        collectingInventories = true;
        try {
            server.publish(Wire.TOPICO_CTL, new Wire.InventarioPedido(inventoryRequest).encode());
            Thread.sleep(Wire.ESPERA_MANIFESTO_MS);
        } finally {
            collectingInventories = false;
        }
        for (Wire.Inventario inventory : receivedInventories) onInventario(inventory.replica(), inventory.chunkIds());
        recoveryInitializing = false;

        // 5. Get every chunk of the catalog. A chunk that no replica returns is lost, which is
        // expected for one sealed without DURAVEL (inside the durability window): it never aborts.
        List<Registo> records = new ArrayList<>();
        for (Catalog.Entry entry : catalog.entries()) {
            FetchedChunk fetched = fetchChunk(entry.chunkId, entry.replicas(), true);
            List<Registo> chunkRecords = null;
            if (fetched != null) {
                try {
                    chunkRecords = Chunk.ler(crypto.open(fetched.sealed())).registos;
                } catch (GeneralSecurityException | IllegalArgumentException e) {
                    events.log("INTEGRIDADE", entry.chunkId + " " + fetched.replica());
                }
            }
            if (chunkRecords == null) {
                catalog.remover(entry.chunkId);   // no copy left: the reconciler must not try to repair it
                events.log(EventLog.ERRO, "total recovery: chunk " + entry.chunkId + " (LSN " + entry.lsnFrom
                        + "-" + entry.lsnTo + ", " + entry.state() + ", copies " + entry.replicas()
                        + ") was returned by no replica; its records are lost");
                continue;
            }
            records.addAll(chunkRecords);
            try {
                prepareChallenges(fetched.sealed());
            } catch (IOException e) {
                events.log(EventLog.ERRO, "possession challenges for " + entry.chunkId + " not saved: " + e.getMessage());
            }
        }

        // 6. Rewrite registos.log atomically and resume after the last recovered LSN. Ranges lost
        // between recovered records are declared first, so the log with those gaps can be opened.
        RecoveredLog recovered = assembleRecoveredLog(records);
        RegistoLog.writeLost(dataDir.resolve(LOG_FILE), recovered.lost());
        replaceLog(recovered.records());
        if (!recovered.lost().isEmpty()) {
            List<String> ranges = new ArrayList<>();
            recovered.lost().forEach((from, to) -> ranges.add(formatLsnRange(from, to)));
            events.log(EventLog.ERRO, "total recovery: LSN " + String.join(", ", ranges) + " lost");
        }

        // 7. RECUPERADO;<lsnDe>;<lsnAte>;<nRegistos>
        List<Registo> log = recovered.records();
        long from = log.isEmpty() ? 0 : log.get(0).lsn;
        long to = log.isEmpty() ? 0 : log.get(log.size() - 1).lsn;
        events.log("RECUPERADO", from + ";" + to + ";" + log.size());
    }

    /** True when this start is a total recovery (master.key and replicas.txt, but no catalogo.txt). */
    boolean recoversOnStartup() {
        return recoverOnStartup;
    }

    private synchronized void replaceLog(List<Registo> records) throws IOException {
        Path log = dataDir.resolve(LOG_FILE);
        StringBuilder text = new StringBuilder();
        for (Registo record : records) text.append(record.toLogLine()).append('\n');
        byte[] bytes = text.toString().getBytes(java.nio.charset.StandardCharsets.UTF_8);
        Path tmp = Files.createTempFile(dataDir, "registos-", ".tmp");
        boolean reopened = false;
        try {
            try (java.nio.channels.FileChannel channel = java.nio.channels.FileChannel.open(tmp,
                    java.nio.file.StandardOpenOption.WRITE, java.nio.file.StandardOpenOption.TRUNCATE_EXISTING)) {
                java.nio.ByteBuffer buffer = java.nio.ByteBuffer.wrap(bytes);
                while (buffer.hasRemaining()) channel.write(buffer);
                channel.force(true);
            }
            registoLog.close();
            try {
                Files.move(tmp, log, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            } catch (java.nio.file.AtomicMoveNotSupportedException e) {
                throw new IOException("atomic move is not supported for " + log, e);
            }
            registoLog = RegistoLog.open(log, ignored -> { });
            reopened = true;
            nextLsn = registoLog.lastLsn() + 1;
        } catch (IOException e) {
            if (!reopened) {
                try {
                    registoLog = RegistoLog.open(log, ignored -> { });
                } catch (IOException reopenFailure) {
                    e.addSuppressed(reopenFailure);
                }
            }
            throw e;
        } finally {
            Files.deleteIfExists(tmp);
        }
    }

    private void replicateChunk(Chunk chunk, ChunkCrypto.Sealed sealed) throws IOException {
        Catalog.Entry entry = catalog.adicionar(sealed.id, chunk.firstLsn(), chunk.lastLsn(), sealed.ciphertext.length);
        replicateEntry(entry, sealed, null);
    }

    /**
     * Sends STORE until the chunk has R confirmed copies (at most MAX_RONDAS rounds).
     * repairOrigin is null on the write path; for a repair it is where the bytes came from
     * ("selados" or the replica that answered FETCH), logged in REPARACAO for each destination.
     */
    private void replicateEntry(Catalog.Entry entry, ChunkCrypto.Sealed sealed, String repairOrigin) throws IOException {
        // A retried replication keeps the copies already sent and confirmed.
        PendingChunk pending = pendingChunks.computeIfAbsent(sealed.id, ignored -> {
            PendingChunk created = new PendingChunk(sealed);
            for (String id : entry.replicas())
                if (replicaRegistry.estado(id) != ReplicaRegistry.State.MORTA) created.confirmed.add(id);
            created.attempted.addAll(entry.replicas());
            created.durable = "DURAVEL".equals(entry.state());
            return created;
        });
        if (!pending.replicationInProgress.compareAndSet(false, true)) return;
        try {
            pending.confirmed.retainAll(catalog.copiasNaoMortas(entry.chunkId, replicaRegistry));
            PubSubHub server = hub;
            if (server == null) return; // The local write-path tests do not start a WebSocket hub.
            Set<String> attempted = pending.attempted;
            for (int round = 1; round <= Wire.MAX_RONDAS && pending.confirmed.size() < Wire.R; round++) {
                int needed = Wire.R - pending.confirmed.size();
                List<String> chosen = replicaRegistry.reserveAndChoose(sealed.id, sealed.ciphertext.length,
                        needed, Set.copyOf(attempted));
                if (chosen.size() < needed) events.log("SUBREPLICADO", sealed.id + " " + (pending.confirmed.size() + chosen.size()) + "/" + Wire.R);
                if (chosen.isEmpty()) break;
                events.log("RONDA", sealed.id + " " + round);
                try {
                    synchronized (pending) {
                        for (String id : chosen) {
                            attempted.add(id);
                            String message = "STORE;" + sealed.id + ";"
                                    + Base64.getEncoder().encodeToString(SealedStore.headerLine(sealed).getBytes(java.nio.charset.StandardCharsets.US_ASCII))
                                    + ";" + Base64.getEncoder().encodeToString(sealed.ciphertext);
                            events.log("STORE", sealed.id + " -> " + id);
                            pending.delivered.add(id);
                            if (server.publish(Wire.topicReplica(id), message) == 0) pending.delivered.remove(id);
                            else if (repairOrigin != null)   // logged before its ACK: the ACK needs this lock
                                events.log("REPARACAO", sealed.id + ";" + repairOrigin + ";" + id);
                        }
                    }
                    long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(Wire.ACK_TIMEOUT_MS);
                    synchronized (pending) {
                        while (pending.confirmed.size() < Wire.R) {
                            long remaining = deadline - System.nanoTime();
                            if (remaining <= 0) break;
                            try { TimeUnit.NANOSECONDS.timedWait(pending, remaining); }
                            catch (InterruptedException e) { Thread.currentThread().interrupt(); break; }
                        }
                    }
                } finally { // also when publishing fails, so no reservation is left behind
                    for (String id : chosen) if (!pending.confirmed.contains(id)) replicaRegistry.libertar(sealed.id, id);
                }
                if (Thread.currentThread().isInterrupted()) return; // leader shutting down: no further rounds
            }
            if (pending.confirmed.size() < Wire.R)
                events.log("SUBREPLICADO", sealed.id + " " + pending.confirmed.size() + "/" + Wire.R);
            finishPending(pending);
        } finally {
            pending.replicationInProgress.set(false);
        }
    }

    private void finishPending(PendingChunk pending) {
        if (pending.confirmed.size() < Wire.R || !pending.finalized.compareAndSet(false, true)) return;
        PubSubHub server = hub;
        Set<String> unconfirmed = new HashSet<>(pending.delivered);
        unconfirmed.removeAll(pending.confirmed);
        try {
            if (server != null) {
                for (String replica : unconfirmed) {
                    int sent = server.publish(Wire.topicReplica(replica), new Wire.Delete(pending.sealed.id).encode());
                    if (sent == 0) {
                        events.log(EventLog.ERRO, "cannot remove unconfirmed STORE for "
                                + pending.sealed.id + " from disconnected replica " + replica);
                        continue;
                    }
                    replicaRegistry.onDelete(replica, pending.sealed.ciphertext.length);
                    events.log("STORE_TARDIO_REMOVIDO", pending.sealed.id + " " + replica);
                }
            }
        } finally {
            pendingChunks.remove(pending.sealed.id, pending);
        }
    }

    private long readManifestVersion() throws IOException {
        Path file = manifestoVersionFile;
        if (!Files.exists(file)) return 0;
        try {
            long version = Long.parseLong(Files.readString(file).trim());
            if (version < 0) throw new NumberFormatException("negative version");
            return version;
        } catch (NumberFormatException e) {
            throw new IOException("invalid manifesto.version", e);
        }
    }

    private void persistManifestVersion(long version) throws IOException {
        writeAtomicReplace(manifestoVersionFile,
                (Long.toString(version) + "\n").getBytes(java.nio.charset.StandardCharsets.US_ASCII));
    }

    private synchronized void prepareChallenges(ChunkCrypto.Sealed sealed) throws IOException, GeneralSecurityException {
        if (challenges.containsKey(sealed.id) || usedChallenges.stream().anyMatch(value -> value.startsWith(sealed.id + ";")))
            return;
        List<Challenge> prepared = new ArrayList<>();
        Set<String> nonces = new HashSet<>();
        int maxStart = Math.max(0, sealed.ciphertext.length - 1);
        for (int i = 0; i < Wire.DESAFIOS_POR_CHUNK; i++) {
            byte[] nonce = new byte[32];
            String nonceText;
            do {
                random.nextBytes(nonce);
                nonceText = Wire.b64(nonce);
            } while (!nonces.add(nonceText));
            int start = random.nextInt(maxStart + 1);
            int length = Math.min(Wire.DESAFIO_BYTES, sealed.ciphertext.length - start);
            byte[] slice = java.util.Arrays.copyOfRange(sealed.ciphertext, start, start + length);
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            digest.update(nonce);
            String expected = java.util.HexFormat.of().formatHex(digest.digest(slice));
            prepared.add(new Challenge(sealed.id, start, length, nonce.clone(), expected));
        }
        challenges.put(sealed.id, List.copyOf(prepared));
        persistChallenges();
    }

    private void loadChallenges() throws IOException {
        Path usedFile = dataDir.resolve("desafios-usados.txt");
        if (Files.exists(usedFile)) usedChallenges.addAll(Files.readAllLines(usedFile));
        Path file = dataDir.resolve("desafios.txt");
        if (Files.exists(file)) {
            for (String line : Files.readAllLines(file)) {
                if (line.isBlank()) continue;
                String[] f = line.split(";", -1);
                if (f.length != 5 || !f[0].matches("[0-9a-f]{64}")) throw new IOException("malformed challenge line");
                try {
                    if (usedChallenges.contains(f[0] + ";" + f[3])) continue;
                    Challenge challenge = new Challenge(f[0], Long.parseLong(f[1]), Integer.parseInt(f[2]),
                            Wire.unb64(f[3]), f[4]);
                    challenges.computeIfAbsent(f[0], ignored -> new ArrayList<>()).add(challenge);
                } catch (IllegalArgumentException e) {
                    throw new IOException("malformed challenge line", e);
                }
            }
            challenges.replaceAll((id, list) -> List.copyOf(list));
        }
    }

    private synchronized void persistChallenges() throws IOException {
        StringBuilder pending = new StringBuilder();
        for (List<Challenge> values : challenges.values()) {
            for (Challenge challenge : values) {
                pending.append(challenge.chunkId()).append(';').append(challenge.start()).append(';')
                        .append(challenge.length()).append(';').append(Wire.b64(challenge.nonce())).append(';')
                        .append(challenge.expected()).append('\n');
            }
        }
        StringBuilder used = new StringBuilder();
        usedChallenges.stream().sorted().forEach(value -> used.append(value).append('\n'));
        writeAtomicReplace(dataDir.resolve("desafios-usados.txt"),
                used.toString().getBytes(java.nio.charset.StandardCharsets.UTF_8));
        writeAtomicReplace(dataDir.resolve("desafios.txt"),
                pending.toString().getBytes(java.nio.charset.StandardCharsets.UTF_8));
    }

    private static void writeAtomicReplace(Path file, byte[] content) throws IOException {
        Path absolute = file.toAbsolutePath();
        Path tmp = Files.createTempFile(absolute.getParent(), absolute.getFileName().toString(), ".tmp");
        try {
            try (java.nio.channels.FileChannel channel = java.nio.channels.FileChannel.open(tmp,
                    java.nio.file.StandardOpenOption.WRITE, java.nio.file.StandardOpenOption.TRUNCATE_EXISTING)) {
                java.nio.ByteBuffer buffer = java.nio.ByteBuffer.wrap(content);
                while (buffer.hasRemaining()) channel.write(buffer);
                channel.force(true);
            }
            try {
                Files.move(tmp, absolute, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            } catch (java.nio.file.AtomicMoveNotSupportedException e) {
                throw new IOException("atomic move is not supported for " + file, e);
            }
        } finally {
            Files.deleteIfExists(tmp);
        }
    }

    // =================================================================== write path

    /**
     * The single entry point of the write path, shared by /registar, the
     * messages of #arquivo and /rajada.
     *
     * The record gets the next LSN and is appended to registos.log; the method
     * only returns after fsync, so the caller may tell the user the LSN knowing
     * the record is durable. If the write fails, nothing changes (the LSN is not consumed).
     */
    synchronized long registar(String autor, String canal, String texto) throws IOException {
        if (closed) {
            throw new IOException("the leader is shutting down");
        }
        Registo registo = new Registo(nextLsn, System.currentTimeMillis(),
                Registo.sanitizeField(autor), Registo.sanitizeField(canal), texto);
        registoLog.append(registo);   // write + fsync (throws without side effects)
        nextLsn++;                    // consumed only once the record is on disk
        events.log(EventLog.REGISTO, "lsn=" + registo.lsn + " autor=" + registo.autor + " canal=" + registo.canal);
        addToOpenChunk(registo);
        return registo.lsn;
    }

    /** Adds a record to the open chunk, starting its timer or sealing it by size. Caller holds the lock. */
    private void addToOpenChunk(Registo registo) {
        if (chunkAberto.isEmpty()) {
            // First record of a new chunk: it must be sealed at most SELAGEM_MS from now.
            long generation = chunkGeneration;
            sealTimer = sealer.schedule(() -> sealOnTimeout(generation), Wire.SELAGEM_MS, TimeUnit.MILLISECONDS);
        }
        chunkAberto.add(registo);
        chunkAbertoBytes += Chunk.recordBytes(registo);
        if (chunkAbertoBytes >= Wire.CHUNK_MAX_BYTES) {
            selar();   // the record that makes the chunk reach the limit seals it right away
        }
    }

    /** Runs on the sealer thread when the SELAGEM_MS timer of chunk generation expires. */
    private synchronized void sealOnTimeout(long generation) {
        // If that chunk was already sealed by size, the open chunk is a newer one with its own timer.
        if (generation == chunkGeneration && !chunkAberto.isEmpty()) {
            selar();
        }
    }

    /**
     * Closes the open chunk, which becomes an immutable Chunk, and hands it to the
     * sealer thread. The next record opens a new chunk. Caller holds the lock.
     */
    private void selar() {
        Chunk chunk = new Chunk(chunkAberto);
        chunkAberto.clear();
        chunkAbertoBytes = Chunk.HEADER_BYTES;
        chunkGeneration++;
        if (sealTimer != null) {
            sealTimer.cancel(false);
            sealTimer = null;
        }
        try {
            sealer.execute(() -> sealAndStore(chunk));
        } catch (RejectedExecutionException e) {
            // Shutting down: the records are safe in registos.log and are re-queued at the next start.
        }
    }

    /**
     * Serializes with padding, encrypts and stores a chunk. Runs on the sealer thread,
     * outside the lock. On failure the chunk is retried after SELAGEM_MS (it is
     * immutable, so retrying is safe; it just gets a new salt, nonce and id).
     */
    private void sealAndStore(Chunk chunk) {
        String range = chunk.firstLsn() + "-" + chunk.lastLsn();
        ChunkCrypto.Sealed sealed;
        try {
            byte[] plaintext = chunk.serializar(Wire.PAD_BYTES);
            sealed = crypto.seal(plaintext);
            sealedStore.write(sealed);
            events.log(EventLog.SELADO, "chunk=" + sealed.id + " lsn=" + range
                    + " registos=" + chunk.registos.size()
                    + " tamanho=" + plaintext.length            // padded plaintext: a multiple of PAD_BYTES
                    + " cifrado=" + sealed.ciphertext.length);  // .bin size = tamanho + 16-byte GCM tag
            prepareChallenges(sealed);
        } catch (IOException | GeneralSecurityException | RuntimeException e) {
            events.log(EventLog.ERRO, "sealing lsn=" + range + " failed (" + e + "); retrying in " + Wire.SELAGEM_MS + " ms");
            try {
                sealer.schedule(() -> sealAndStore(chunk), Wire.SELAGEM_MS, TimeUnit.MILLISECONDS);
            } catch (RejectedExecutionException shuttingDown) {
                // The records stay in registos.log and are re-queued at the next start.
            }
            return;
        }
        replicate(chunk, sealed, 0);   // on the replicator thread: the sealer never waits for ACKs
    }

    /**
     * Runs replicateChunk on the replicator thread after delayMs. The chunk is already
     * stored in selados/, so a failure retries the replication, never the sealing
     * (sealing again would put the same LSNs in a second chunk).
     */
    private void replicate(Chunk chunk, ChunkCrypto.Sealed sealed, long delayMs) {
        try {
            replicator.schedule(() -> {
                try {
                    replicateChunk(chunk, sealed);
                } catch (IOException | RuntimeException e) {
                    events.log(EventLog.ERRO, "replicating chunk=" + sealed.id + " failed (" + e + "); retrying in "
                            + Wire.ACK_TIMEOUT_MS + " ms");
                    replicate(chunk, sealed, Wire.ACK_TIMEOUT_MS);
                }
            }, delayMs, TimeUnit.MILLISECONDS);
        } catch (RejectedExecutionException shuttingDown) {
            // The chunk stays in selados/ for reconciliation after restart.
        }
    }

    /**
     * Injects n synthetic records through registar, one every
     * intervalMs, in the calling thread. Returns {firstLsn, lastLsn}.
     */
    long[] rajada(String autor, String canal, int n, long intervalMs) throws IOException, InterruptedException {
        String burstId = randomAlphanumeric(6);
        long firstLsn = -1;
        long lastLsn = -1;
        for (int i = 1; i <= n; i++) {
            lastLsn = registar(autor, canal, syntheticText(burstId, i, n));
            if (firstLsn < 0) {
                firstLsn = lastLsn;
            }
            if (intervalMs > 0 && i < n) {
                Thread.sleep(intervalMs);
            }
        }
        return new long[] {firstLsn, lastLsn};
    }

    /** Text like "rajada k3x9ab 7/500 " followed by random letters and digits, BURST_TEXT_CHARS long. */
    private static String syntheticText(String burstId, int i, int n) {
        String prefix = "rajada " + burstId + " " + i + "/" + n + " ";
        return prefix + randomAlphanumeric(Math.max(0, BURST_TEXT_CHARS - prefix.length()));
    }

    private static String randomAlphanumeric(int length) {
        final String alphabet = "abcdefghijklmnopqrstuvwxyz0123456789";
        ThreadLocalRandom random = ThreadLocalRandom.current();
        StringBuilder text = new StringBuilder(length);
        for (int i = 0; i < length; i++) {
            text.append(alphabet.charAt(random.nextInt(alphabet.length())));
        }
        return text.toString();
    }

    /**
     * Stops the leader: no more records are accepted, chunks already sealed finish being
     * written and pending timers are dropped. The records of the open chunk are safe in
     * registos.log and are re-queued at the next start.
     */
    @Override
    public void close() {
        synchronized (this) {
            if (closed) {
                return;
            }
            closed = true;
            if (sealTimer != null) {
                sealTimer.cancel(false);
            }
        }
        Reconciler currentReconciler = reconciler;
        if (currentReconciler != null) currentReconciler.close();
        burstRunner.shutdownNow();   // interrupts a running /rajada
        sealer.shutdown();
        try {
            burstRunner.awaitTermination(10, TimeUnit.SECONDS);
            sealer.awaitTermination(10, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        // Only after the sealer, which hands it chunks; interrupting it ends a pending ACK wait.
        replicator.shutdownNow();
        try {
            replicator.awaitTermination(10, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        PubSubHub server = hub;
        if (server != null) {
            try { server.stop(1_000); }
            catch (InterruptedException e) { Thread.currentThread().interrupt(); }
        }
        try {
            registoLog.close();
            events.close();
        } catch (IOException e) {
            System.err.println("[leader] error while closing files: " + e);
        }
    }

    // =================================================================== Discord

    @Override
    public void onGuildReady(GuildReadyEvent event) {
        // The guild commands are already registered in Discord; registering them again
        // is only needed when they change: run once with -Dtpf.registarComandos=true.
        if (!Boolean.getBoolean("tpf.registarComandos")) {
            return;
        }
        event.getGuild().updateCommands().addCommands(
                Commands.slash("registar", "Regista um texto no arquivo").addOption(OptionType.STRING, "texto", "Texto a registar", true),
                Commands.slash("estado", "Ver o estado do sistema"),
                Commands.slash("config", "Configura parâmetros do sistema").addOption(OptionType.INTEGER, "r", "Fator de replicação", true),
                Commands.slash("recuperar", "Recupera os dados entre dois IDs").addOption(OptionType.INTEGER, "de", "Valor inicial", true).addOption(OptionType.INTEGER, "ate", "Valor final", true),
                Commands.slash("replica-token", "Gera um token de réplica"),
                Commands.slash("replica-remover", "Remove a réplica com um dado id").addOption(OptionType.STRING, "id", "ID da réplica", true),
                Commands.slash("rajada", "Faz uma rajada de n mensagens com intervaloMs").addOption(OptionType.INTEGER, "n", "Número de mensagens", true).addOption(OptionType.INTEGER, "intervaloms", "Intervalo em milissegundos", true)
        ).queue();
    }

    @Override
    public void onShutdown(ShutdownEvent event) {
        close();
    }

    /** Every human message written in #arquivo is archived through the same path as /registar. */
    @Override
    public void onMessageReceived(MessageReceivedEvent event) {
        if (event.getAuthor().isBot() || event.isWebhookMessage()) return;           // bots, including this one
        if (!event.isFromGuild() || !ARCHIVE_CHANNEL.equals(event.getChannel().getName())) return;
        Message message = event.getMessage();
        if (message.getType().isSystem()) return;                                     // joins, pins, ...

        String texto = messageText(message);
        if (texto.isBlank()) return;

        try {
            long lsn = registar(event.getAuthor().getName(), event.getChannel().getName(), texto);
            String answer = "Registado com LSN " + lsn + ".";
            // Replying needs the "read message history" permission; fall back to a plain message.
            message.reply(answer).mentionRepliedUser(false)
                    .queue(null, failure -> event.getChannel().sendMessage(answer).queue());
        } catch (IOException e) {
            events.log(EventLog.ERRO, "registar (#" + ARCHIVE_CHANNEL + ") failed: " + e.getMessage());
            event.getChannel().sendMessage("Erro: não foi possível registar a mensagem (" + e.getMessage() + ").").queue();
        }
    }

    /** The message text plus the URL of each attachment, one per line. */
    private static String messageText(Message message) {
        StringBuilder text = new StringBuilder(message.getContentRaw());
        for (Message.Attachment attachment : message.getAttachments()) {
            if (text.length() > 0) text.append('\n');
            text.append(attachment.getUrl());
        }
        return text.toString();
    }

    @Override
    public void onSlashCommandInteraction(SlashCommandInteractionEvent event) {
        if (!ARCHIVE_CHANNEL.equals(event.getChannel().getName())) {
            event.reply("Este comando só funciona no canal #arquivo.").setEphemeral(true).queue();
            return;
        }
        switch (event.getName()) {
            case "registar" -> handleRegistar(event);
            case "rajada" -> handleRajada(event);

            case "estado" -> event.reply(systemStatus()).queue();

            case "config" -> {
                if (!requireAdmin(event)) return;
                int r = event.getOption("r").getAsInt();
                if (r <= 0) {
                    event.reply("Erro: r tem de ser um inteiro positivo.").setEphemeral(true).queue();
                    return;
                }
                Wire.configureR(r);
                events.log("CONFIG", "R=" + r);
                event.reply("Fator de replicação definido para R=" + r + ". A reconciliação converge em segundo plano.").queue();
            }

            case "recuperar" -> {
                long de = event.getOption("de").getAsLong();
                long ate = event.getOption("ate").getAsLong();
                if (de > ate) {
                    event.reply("O primeiro valor tem de ser menor que o segundo").setEphemeral(true).queue();
                    return;
                }
                event.deferReply().queue();
                CompletableFuture.runAsync(() -> {
                    try {
                        List<Registo> records = recovery.recuperar(de, ate);
                        StringBuilder answer = new StringBuilder("Registos recuperados: ").append(records.size())
                                .append("\n").append(recoverySummary()).append('\n');
                        for (Registo record : records)
                            answer.append(record.lsn).append(" · ").append(record.autor).append(": ").append(record.texto).append('\n');
                        String text = answer.toString();
                        if (text.length() <= 1_800) event.getHook().editOriginal(text).queue();
                        else {
                            byte[] attachment = text.getBytes(java.nio.charset.StandardCharsets.UTF_8);
                            event.getHook().editOriginal("Recuperados " + records.size() + " registos.")
                                    .setFiles(List.of(net.dv8tion.jda.api.utils.FileUpload.fromData(attachment, "recuperacao.txt")))
                                    .queue();
                        }
                    } catch (Exception e) {
                        events.log("ERRO", "partial recovery failed: " + e.getMessage());
                        event.getHook().editOriginal("Erro na recuperação: " + e.getMessage() + "\n"
                                + recoverySummary()).queue();
                    }
                });
            }

            case "replica-token" -> {
                if (!requireAdmin(event)) return;
                if (hub == null) { event.reply("Erro: o hub de réplicas não está ativo.").setEphemeral(true).queue(); return; } event.reply("Token de registo (válido durante 10 minutos, uso único): `" + hub.gerarToken() + "`.").setEphemeral(true).queue();
            }

            case "replica-remover" -> {
                if (!requireAdmin(event)) return;
                String id = event.getOption("id").getAsString(); try { if (hub == null || !hub.registeredIds().containsKey(id)) { event.reply("Erro: réplica desconhecida: " + id).setEphemeral(true).queue(); return; } hub.removeReplica(id); replicaRegistry.remove(id); event.reply("Réplica `" + id + "` removida do registo.").queue(); } catch (IOException e) { event.reply("Erro ao remover a réplica: " + e.getMessage()).setEphemeral(true).queue(); }
            }

            default -> event.reply("Comando desconhecido.").queue();
        }
    }

    /** /registar <texto>: answers with the LSN only after the record is in registos.log. */
    private void handleRegistar(SlashCommandInteractionEvent event) {
        String texto = event.getOption("texto").getAsString();
        if (texto.isBlank()) {
            event.reply("Erro: o texto não pode estar vazio.").setEphemeral(true).queue();
            return;
        }
        try {
            long lsn = registar(event.getUser().getName(), event.getChannel().getName(), texto);
            event.reply("Registado com LSN " + lsn + ".").queue();
        } catch (IOException e) {
            events.log(EventLog.ERRO, "/registar failed: " + e.getMessage());
            event.reply("Erro: não foi possível registar (" + e.getMessage() + ").").setEphemeral(true).queue();
        }
    }

    /** /rajada <n> <intervaloMs> (admin only): synthetic records through the same path as /registar. */
    private void handleRajada(SlashCommandInteractionEvent event) {
        if (!requireAdmin(event)) return;
        int n = event.getOption("n").getAsInt();
        int intervalMs = event.getOption("intervaloms").getAsInt();
        if (n <= 0 || n > MAX_BURST_RECORDS || intervalMs < 0 || intervalMs > MAX_BURST_INTERVAL_MS) {
            event.reply("Erro: n tem de estar entre 1 e " + MAX_BURST_RECORDS + " e intervaloMs entre 0 e "
                    + MAX_BURST_INTERVAL_MS + ".").setEphemeral(true).queue();
            return;
        }

        String autor = event.getUser().getName();
        MessageChannel channel = event.getChannel();

        // The burst runs on its own thread: the JDA thread must stay free for other events.
        Runnable startBurst = () -> {
            try {
                burstRunner.execute(() -> {
                    try {
                        long[] lsns = rajada(autor, channel.getName(), n, intervalMs);
                        channel.sendMessage("Rajada concluída: " + n + " registos, LSN " + lsns[0] + "–" + lsns[1] + ".").queue();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();   // leader shutting down
                    } catch (IOException e) {
                        events.log(EventLog.ERRO, "/rajada interrupted: " + e.getMessage());
                        channel.sendMessage("Rajada interrompida: " + e.getMessage()).queue();
                    }
                });
            } catch (RejectedExecutionException e) {
                channel.sendMessage("Erro: o líder está a terminar.").queue();
            }
        };
        // Start only once the reply is sent, so "concluída" never shows up before "a injetar".
        event.replyFormat("A injetar %d registos sintéticos com intervalo de %d ms…", n, intervalMs)
                .queue(sent -> startBurst.run(), failure -> startBurst.run());
    }

    /** Replies with an error and returns false if the member lacks the admin-arquivo role. */
    private static boolean requireAdmin(SlashCommandInteractionEvent event) {
        Member member = event.getMember();
        boolean admin = member != null && member.getRoles().stream().anyMatch(role -> role.getName().equals(ADMIN_ROLE));
        if (!admin) {
            event.reply("Comando exclusivo a membros com o papel " + ADMIN_ROLE + ".").setEphemeral(true).queue();
        }
        return admin;
    }

    private String systemStatus() {
        replicaRegistry.atualizarEstados(System.currentTimeMillis());
        StringBuilder status = new StringBuilder("Réplicas:\n");
        for (ReplicaRegistry.Snapshot replica : replicaRegistry.snapshots()) {
            long chunks = catalog.entries().stream().filter(e -> e.replicas().contains(replica.id)).count();
            status.append("• ").append(replica.id).append(": ").append(replica.state)
                    .append(" · ").append(replica.used).append('/').append(replica.quota).append(" bytes · ")
                    .append(chunks).append(" chunks · manifesto v").append(replica.manifestVersion)
                    .append(replica.responseTimeMs == Long.MAX_VALUE ? "" : " · resposta " + replica.responseTimeMs + " ms")
                    .append('\n');
        }
        long under = 0, exact = 0, excess = 0;
        for (Catalog.Entry entry : catalog.entries()) {
            int copies = catalog.copiasNaoMortas(entry.chunkId, replicaRegistry).size();
            if (copies < Wire.R) under++;
            else if (copies == Wire.R) exact++;
            else excess++;
        }
        status.append("Chunks: SELADO=").append(catalog.countState("SELADO"))
                .append(", DURAVEL=").append(catalog.countState("DURAVEL"))
                .append(", <R=").append(under).append(", =R=").append(exact).append(", >R=").append(excess)
                .append("\nManifesto: v").append(manifestVersion)
                .append(" · reparações em curso: ").append(pendingChunks.size());
        return status.toString();
    }

    // =================================================================== helpers

    private static ThreadFactory daemonThreads(String name) {
        return runnable -> {
            Thread thread = new Thread(runnable, name);
            thread.setDaemon(true);   // the process lives as long as JDA does
            return thread;
        };
    }
}
