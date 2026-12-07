package tpf;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;

/** Focused checks for deterministic placement, atomic reservations and the durable catalog. */
final class E203CoreTest {
    private E203CoreTest() { }

    static void run() throws Exception {
        TestSupport.section("E203CoreTest");
        placementDistribution();
        reservationAtomicity();
        suspectCandidatesAndSpace();
        catalogPersistence();
        excessCopiesIgnoreDeadReplicas();
        catalogManifestRoundTrip();
        wireRoundTrips();
        faultInjectionProperties();
    }

    private static void suspectCandidatesAndSpace() throws Exception {
        ReplicaRegistry registry = new ReplicaRegistry((id, before, after) -> { });
        registry.onHeartbeat("a", 0, 1_000_000, 0);
        Thread.sleep(Wire.SUSPEITA_MS + 100);
        TestSupport.check(registry.estado("a") == ReplicaRegistry.State.SUSPEITA
                        && registry.reserveAndChoose("chunk-s", 1_000, 1, Set.of()).equals(List.of("a")),
                "a SUSPEITA replica is still a placement candidate (only MORTA is excluded)");
        registry.libertar("chunk-s", "a");

        // The replica's heartbeat already counts the chunk when its ACK is processed.
        registry.onHeartbeat("a", 0, 1_000_000, 0);
        registry.reserveAndChoose("chunk-h", 70_000, 1, Set.of());
        registry.onHeartbeat("a", 70_000, 1_000_000, 0);
        registry.confirmarReserva("chunk-h", "a", 70_000);
        registry.onHeartbeat("a", 70_000, 1_000_000, 0);
        ReplicaRegistry.Snapshot afterHb = snapshot(registry, "a");
        TestSupport.check(afterHb.used == 70_000 && afterHb.reserved == 0,
                "the next heartbeat corrects a chunk counted by both a heartbeat and its ACK");

        // An ACK that arrives after ACK_TIMEOUT_MS released its reservation.
        registry.reserveAndChoose("chunk-late", 70_000, 1, Set.of());
        registry.libertar("chunk-late", "a");
        registry.reserveAndChoose("chunk-other", 70_000, 1, Set.of());
        registry.confirmarReserva("chunk-late", "a", 70_000);
        TestSupport.check(snapshot(registry, "a").reserved == 70_000,
                "a late ACK does not release the reservation of another chunk");
    }

    private static ReplicaRegistry.Snapshot snapshot(ReplicaRegistry registry, String id) {
        return registry.snapshots().stream().filter(s -> s.id.equals(id)).findFirst().orElseThrow();
    }

    private static void placementDistribution() {
        Placement placement = new Placement(1.0, 0);
        List<Placement.Candidate> candidates = List.of(
                new Placement.Candidate("a", 8_000_000), new Placement.Candidate("b", 2_000_000),
                new Placement.Candidate("c", 4_000_000), new Placement.Candidate("d", 6_000_000));
        int[] first = new int[4];
        boolean distinct = true, deterministic = true;
        for (int i = 0; i < 10_000; i++) {
            String id = "chunk-" + i;
            List<String> selected = placement.choose(id, 1, 3, candidates, Set.of());
            distinct &= selected.size() == 3 && Set.copyOf(selected).size() == 3;
            deterministic &= selected.equals(placement.choose(id, 1, 3, candidates, Set.of()));
            first["abcd".indexOf(selected.get(0))]++;
        }
        TestSupport.check(distinct, "placement selects R distinct candidates");
        TestSupport.check(deterministic, "placement is deterministic for a fixed chunk and free-space view");
        TestSupport.check(Math.abs(first[0] / 10_000.0 - 0.40) < 0.03
                        && Math.abs(first[1] / 10_000.0 - 0.10) < 0.025,
                "alpha=1 first-choice share follows free space (8 MB about 40%, 2 MB about 10%)");
    }

    private static void reservationAtomicity() throws Exception {
        ReplicaRegistry registry = new ReplicaRegistry((id, before, after) -> { });
        registry.onHeartbeat("a", 0, 150_000, 0);
        registry.onHeartbeat("b", 0, 150_000, 0);
        CountDownLatch start = new CountDownLatch(1);
        var pool = Executors.newFixedThreadPool(2);
        try {
            var one = pool.submit(() -> { start.await(); return registry.reserveAndChoose("chunk-1", 70_000, 1, Set.of()); });
            var two = pool.submit(() -> { start.await(); return registry.reserveAndChoose("chunk-2", 70_000, 1, Set.of()); });
            start.countDown();
            List<String> first = one.get(), second = two.get();
            TestSupport.check(first.size() == 1 && second.size() == 1 && !first.get(0).equals(second.get(0)),
                    "concurrent selections reserve capacity before another chunk is placed");
            ReplicaRegistry.Snapshot reserved = registry.snapshots().stream()
                    .filter(s -> s.id.equals(first.get(0))).findFirst().orElseThrow();
            TestSupport.check(reserved.reserved == 70_000 && reserved.free() == 80_000,
                    "reservation reduces effective free space immediately");
            TestSupport.check(registry.confirmarReserva("chunk-1", first.get(0), 70_000)
                            && registry.snapshots().stream().filter(s -> s.id.equals(first.get(0)))
                            .findFirst().orElseThrow().used == 70_000,
                    "valid ACK transfers reserved bytes to used bytes");
            registry.libertar("chunk-2", second.get(0));
            TestSupport.check(registry.snapshots().stream().filter(s -> s.id.equals(second.get(0)))
                            .findFirst().orElseThrow().reserved == 0,
                    "timeout releases its pending reservation");
        } finally { pool.shutdownNow(); }
    }

    private static void catalogPersistence() throws Exception {
        Path dir = TestSupport.tempDir("tpf-e203-catalog-");
        try {
            Path file = dir.resolve("catalogo.txt");
            Catalog catalog = new Catalog(file);
            Catalog.Entry entry = catalog.adicionar("a".repeat(64), 1, 4, 8192);
            catalog.confirmar(entry.chunkId, "replica-a");
            catalog.marcarDuravel(entry.chunkId);
            String line = Files.readString(file, StandardCharsets.UTF_8).trim();
            TestSupport.check(line.equals("a".repeat(64) + ";1;4;8192;replica-a;DURAVEL"),
                    "catalog uses the required line format and atomic rewrite");
            Catalog reloaded = new Catalog(file);
            TestSupport.check(reloaded.get(entry.chunkId).state().equals("DURAVEL")
                            && reloaded.copias(entry.chunkId).equals(Set.of("replica-a")),
                    "catalog loads confirmed copies and state after leader restart");
        } finally { TestSupport.deleteRecursively(dir); }
    }

    private static void excessCopiesIgnoreDeadReplicas() throws Exception {
        Path dir = TestSupport.tempDir("tpf-e204-excess-");
        try {
            Catalog catalog = new Catalog(dir.resolve("catalogo.txt"));
            ReplicaRegistry registry = new ReplicaRegistry((id, before, after) -> { });
            String chunkId = "e".repeat(64);
            catalog.adicionar(chunkId, 1, 1, 4096);
            for (String id : List.of("replica-a", "replica-b", "replica-c", "replica-d", "replica-e")) {
                registry.registerKnown(id);
                catalog.adicionarReplica(chunkId, id);
                if (!id.equals("replica-d")) registry.onHeartbeat(id, 0, 1_000_000, 0);
            }

            Map<String, ReplicaRegistry.Snapshot> snapshots = snapshotsById(registry);
            Set<String> live = catalog.copiasNaoMortas(chunkId, registry);
            TestSupport.check(live.size() == 4
                            && LeaderBot.replicasToRemove(live, 4, snapshots).isEmpty(),
                    "a dead catalog copy does not cause a live replica to be deleted");

            registry.onHeartbeat("replica-d", 0, 1_000_000, 0);
            snapshots = snapshotsById(registry);
            live = catalog.copiasNaoMortas(chunkId, registry);
            List<String> remove = LeaderBot.replicasToRemove(live, 4, snapshots);
            TestSupport.check(live.size() == 5 && remove.size() == 1 && live.contains(remove.get(0)),
                    "a returning replica makes only the actual live excess removable");
        } finally { TestSupport.deleteRecursively(dir); }
    }

    private static Map<String, ReplicaRegistry.Snapshot> snapshotsById(ReplicaRegistry registry) {
        Map<String, ReplicaRegistry.Snapshot> result = new HashMap<>();
        for (ReplicaRegistry.Snapshot snapshot : registry.snapshots()) result.put(snapshot.id, snapshot);
        return result;
    }

    private static void catalogManifestRoundTrip() throws Exception {
        Path dir = TestSupport.tempDir("tpf-e204-manifest-");
        try {
            Catalog source = new Catalog(dir.resolve("source.txt"));
            String id = "b".repeat(64);
            source.adicionar(id, 7, 12, 4096);
            source.adicionarReplica(id, "replica-b");
            source.marcarDuravel(id);
            byte[] manifest = source.paraManifesto();

            Catalog restored = new Catalog(dir.resolve("restored.txt"));
            restored.deManifesto(manifest);
            TestSupport.check(restored.chunksEntre(10, 11).size() == 1
                            && restored.get(id).state().equals("DURAVEL")
                            && restored.copias(id).equals(Set.of("replica-b")),
                    "manifest round-trip restores ranges, copies and durability state");
            TestSupport.check(restored.removerReplica(id, "replica-b")
                            && restored.copias(id).isEmpty(),
                    "removing a replica persists the updated placement");
        } finally { TestSupport.deleteRecursively(dir); }
    }

    private static void wireRoundTrips() {
        String id = "c".repeat(64);
        Wire.Data data = new Wire.Data("replica-a", "request-1", id, 1, "salt", "nonce", "bytes");
        TestSupport.check(Wire.Data.decode(data.encode()).equals(data),
                "DATA encodes and decodes all fields without losing request identity");
        Wire.Inventario inventory = new Wire.Inventario("replica-a", "request-2", List.of(id));
        TestSupport.check(Wire.Inventario.decode(inventory.encode()).equals(inventory),
                "inventory count and chunk IDs survive a wire round-trip");
    }

    private static void faultInjectionProperties() throws Exception {
        ReplicaRegistry registry = new ReplicaRegistry((id, before, after) -> { });
        registry.onHeartbeat("fault-a", 0, 100_000, 0);
        System.setProperty("tpf.falha1", "true");
        try {
            registry.reserveAndChoose("fault-chunk", 1_000, 1, Set.of());
            TestSupport.check(snapshot(registry, "fault-a").reserved == 0,
                    "failure 1 disables capacity reservations");
        } finally {
            System.clearProperty("tpf.falha1");
        }

        Path dir = TestSupport.tempDir("tpf-e204-fault4-");
        try {
            Catalog catalog = new Catalog(dir.resolve("catalogo.txt"));
            String id = "d".repeat(64);
            catalog.adicionar(id, 1, 1, 10);
            catalog.adicionarReplica(id, "fault-a");
            Thread.sleep(Wire.SUSPEITA_MS + 30);
            TestSupport.check(catalog.copiasNaoMortas(id, registry).equals(Set.of("fault-a")),
                    "normal reconciliation counts SUSPEITA copies");
            System.setProperty("tpf.falha4", "true");
            try {
                TestSupport.check(catalog.copiasNaoMortas(id, registry).isEmpty(),
                        "failure 4 incorrectly ignores SUSPEITA copies");
            } finally {
                System.clearProperty("tpf.falha4");
            }
        } finally {
            TestSupport.deleteRecursively(dir);
        }

        ChunkCrypto crypto = new ChunkCrypto(new byte[32], Wire.KEY_VERSION);
        byte[] plaintext = "fault injection payload".getBytes(StandardCharsets.UTF_8);
        System.setProperty("tpf.falha2", "true");
        try {
            ChunkCrypto.Sealed wrongId = crypto.seal(plaintext);
            TestSupport.check(wrongId.id.equals(ChunkCrypto.sha256Hex(plaintext)),
                    "failure 2 computes the chunk ID from plaintext");
            TestSupport.expectThrows(java.security.GeneralSecurityException.class,
                    "failure 2 is rejected by ciphertext hash verification",
                    () -> crypto.open(wrongId));
        } finally {
            System.clearProperty("tpf.falha2");
        }

        System.setProperty("tpf.falha6", "true");
        try {
            ChunkCrypto.Sealed fixedNonce = crypto.seal(plaintext);
            TestSupport.check(java.util.Arrays.equals(fixedNonce.nonce, new byte[ChunkCrypto.NONCE_BYTES]),
                    "failure 6 reuses an all-zero nonce");
        } finally {
            System.clearProperty("tpf.falha6");
        }
    }
}
