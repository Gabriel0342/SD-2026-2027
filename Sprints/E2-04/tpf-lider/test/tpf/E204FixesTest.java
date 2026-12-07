package tpf;

import static tpf.TestSupport.check;
import static tpf.TestSupport.expectThrows;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.stream.Stream;

/**
 * Checks of the E2-04 review fixes: timing and HB format of the specification, FETCH order by
 * heartbeat response time, SUSPEITA/MORTA transitions, and a total recovery that tolerates lost
 * chunks and only runs when the leader's disk was really lost.
 */
final class E204FixesTest {

    private E204FixesTest() {
    }

    static void run() throws Exception {
        TestSupport.section("E204FixesTest");
        timingFollowsSpecification();
        heartbeatFormat();
        heartbeatResponseTime();
        stateTransitionsAreReported();
        lostRangesAreTheOnlyAllowedLogGaps();
        recoveredLogAssembly();
        catalogForgetsLostChunk();
        recoveryOnlyWhenTheDiskWasLost();
        recoveredRecordsAreNotSealedAgain();
    }

    private static void timingFollowsSpecification() {
        check(System.getProperty("tpf.morta") != null || Wire.MORTA_MS == 30_000,
                "MORTA_MS is 30 000 ms, as in the specification");
    }

    private static void heartbeatFormat() {
        Wire.Hb hb = new Wire.Hb("replica-a", 1234, 8_388_608, 4096, 1, 3);
        check(hb.encode().equals("HB;replica-a;1234;8388608;4096;1;3"),
                "HB is HB;<replica>;<hb>;<quota>;<usados>;<nChunks>;<versaoManifesto>");
        check(Wire.Hb.decode(hb.encode()).equals(hb), "HB survives a wire round-trip");
        expectThrows(IllegalArgumentException.class, "the old HB;<id>;<usados>;<quota>;<versao> is rejected",
                () -> Wire.Hb.decode("HB;replica-a;0;100;0"));
    }

    private static void heartbeatResponseTime() {
        HeartbeatMonitor monitor = new HeartbeatMonitor();
        check(monitor.responseTimeMs() == Long.MAX_VALUE, "a replica without heartbeats has no response time");
        long now = System.currentTimeMillis();
        monitor.onHeartbeat(now - 100);
        monitor.onHeartbeat(now - 300);
        long average = monitor.responseTimeMs();
        check(average >= 200 && average < 300, "the response time is the average of arrival - <hb> (" + average + " ms)");
        for (int i = 0; i < HeartbeatMonitor.RESPONSE_SAMPLES; i++) monitor.onHeartbeat(System.currentTimeMillis());
        check(monitor.responseTimeMs() < 100, "only the last " + HeartbeatMonitor.RESPONSE_SAMPLES + " heartbeats count");

        ReplicaRegistry registry = new ReplicaRegistry((id, before, after) -> { });
        long sent = System.currentTimeMillis();
        registry.onHeartbeat(new Wire.Hb("slow", sent - 400, 1_000_000, 0, 0, 1));
        registry.onHeartbeat(new Wire.Hb("fast", sent, 1_000_000, 0, 0, 2));
        Map<String, ReplicaRegistry.Snapshot> snapshots = new HashMap<>();
        for (ReplicaRegistry.Snapshot snapshot : registry.snapshots()) snapshots.put(snapshot.id, snapshot);
        check(snapshots.get("fast").manifestVersion == 2 && snapshots.get("slow").manifestVersion == 1,
                "the leader keeps the manifest version each replica announces in HB");
        List<String> order = Stream.of("slow", "fast").sorted(LeaderBot.fastestFirst(snapshots)).toList();
        check(order.equals(List.of("fast", "slow")),
                "FETCH asks first the replica with the lowest heartbeat response time");
    }

    private static void stateTransitionsAreReported() throws InterruptedException {
        List<String> transitions = new ArrayList<>();
        ReplicaRegistry registry = new ReplicaRegistry(
                (id, before, after) -> transitions.add(id + " " + before + " " + after));
        registry.onHeartbeat("a", 0, 1_000, 0);
        Thread.sleep(Wire.SUSPEITA_MS + 100);
        registry.atualizarEstados(System.currentTimeMillis());
        check(transitions.equals(List.of("a MORTA VIVA", "a VIVA SUSPEITA")),
                "every state transition reaches the listener (logged as SUSPEITA/MORTA events)");
    }

    private static void lostRangesAreTheOnlyAllowedLogGaps() throws IOException {
        Path dir = TestSupport.tempDir("tpf-e204-gaps-");
        try {
            Path log = dir.resolve(LeaderBot.LOG_FILE);
            Files.writeString(log, line(1) + line(2) + line(5) + line(6));
            expectThrows(IllegalStateException.class, "an undeclared LSN gap is still refused",
                    () -> RegistoLog.open(log, ignored -> { }).close());
            RegistoLog.writeLost(log, new TreeMap<>(Map.of(3L, 3L)));
            expectThrows(IllegalStateException.class, "a gap only partly declared is refused",
                    () -> RegistoLog.open(log, ignored -> { }).close());
            RegistoLog.writeLost(log, new TreeMap<>(Map.of(3L, 4L)));
            try (RegistoLog opened = RegistoLog.open(log, ignored -> { })) {
                check(opened.lastLsn() == 6, "a gap declared in " + RegistoLog.LOST_FILE + " is accepted");
            }
            RegistoLog.writeLost(log, new TreeMap<>());
            check(!Files.exists(dir.resolve(RegistoLog.LOST_FILE)), "without lost ranges there is no "
                    + RegistoLog.LOST_FILE);
        } finally {
            TestSupport.deleteRecursively(dir);
        }
    }

    private static void recoveredLogAssembly() {
        LeaderBot.RecoveredLog middle = LeaderBot.assembleRecoveredLog(
                List.of(record(5), record(1), record(2), record(6), record(2)));
        check(lsns(middle.records()).equals(List.of(1L, 2L, 5L, 6L)),
                "recovered records are sorted by LSN, each LSN once");
        check(middle.lost().equals(Map.of(3L, 4L)), "the LSNs of a chunk no replica returned are reported as lost");
        LeaderBot.RecoveredLog leading = LeaderBot.assembleRecoveredLog(List.of(record(4), record(5)));
        check(leading.lost().equals(Map.of(1L, 3L)), "a lost first chunk is reported as LSN 1-3");
    }

    private static void catalogForgetsLostChunk() throws IOException {
        Path dir = TestSupport.tempDir("tpf-e204-catalog-");
        try {
            Path file = dir.resolve(LeaderBot.CATALOG_FILE);
            Catalog catalog = new Catalog(file);
            String id = "c".repeat(64);
            catalog.adicionar(id, 1, 2, 4096);
            check(catalog.remover(id) && new Catalog(file).entries().isEmpty(),
                    "a chunk lost in a total recovery is removed from catalogo.txt");
        } finally {
            TestSupport.deleteRecursively(dir);
        }
    }

    private static void recoveryOnlyWhenTheDiskWasLost() throws IOException {
        Path dir = TestSupport.tempDir("tpf-e204-start-");
        Path keyFirst = TestSupport.tempDir("tpf-e204-key-");
        try {
            LeaderBot bot = new LeaderBot(dir);
            check(!bot.recoversOnStartup() && Files.exists(dir.resolve(LeaderBot.CATALOG_FILE)),
                    "the first start creates an empty catalogo.txt");
            bot.close();

            Files.writeString(dir.resolve(PubSubHub.REPLICAS_FILE), "");   // replicas registered, nothing sealed
            bot = new LeaderBot(dir);
            check(!bot.recoversOnStartup(), "restarting before the first chunk is sealed is a normal start");
            bot.close();

            // The disk is lost: only master.key and replicas.txt are left.
            try (Stream<Path> files = Files.list(dir)) {
                for (Path file : files.toList()) {
                    String name = file.getFileName().toString();
                    if (!name.equals(LeaderBot.MASTER_KEY_FILE) && !name.equals(PubSubHub.REPLICAS_FILE))
                        TestSupport.deleteRecursively(file);
                }
            }
            bot = new LeaderBot(dir);
            check(bot.recoversOnStartup(), "with only master.key and replicas.txt the leader runs the total recovery");
            bot.close();

            byte[] key = new byte[32];
            new SecureRandom().nextBytes(key);
            Files.write(keyFirst.resolve(LeaderBot.MASTER_KEY_FILE), key);   // head -c 32 /dev/urandom > master.key
            bot = new LeaderBot(keyFirst);
            check(!bot.recoversOnStartup(), "a master.key created before the first start is not a lost disk");
            bot.close();
        } finally {
            TestSupport.deleteRecursively(dir);
            TestSupport.deleteRecursively(keyFirst);
        }
    }

    /** After a total recovery selados/ is empty: the catalog, not selados/, says the records are sealed. */
    private static void recoveredRecordsAreNotSealedAgain() throws Exception {
        Path dir = TestSupport.tempDir("tpf-e204-reseal-");
        try {
            new LeaderBot(dir).close();
            Files.writeString(dir.resolve(LeaderBot.LOG_FILE), line(1) + line(2) + line(3));
            new Catalog(dir.resolve(LeaderBot.CATALOG_FILE)).adicionar("e".repeat(64), 1, 3, 4096);
            LeaderBot bot = new LeaderBot(dir);
            Thread.sleep(Wire.SELAGEM_MS + 500);
            bot.close();
            try (Stream<Path> sealed = Files.list(dir.resolve(LeaderBot.SEALED_DIR))) {
                check(sealed.noneMatch(p -> p.toString().endsWith(SealedStore.BIN)),
                        "records already in a catalogued chunk are not sealed again at the next start");
            }
        } finally {
            TestSupport.deleteRecursively(dir);
        }
    }

    // ---------------------------------------------------------------- helpers

    private static Registo record(long lsn) {
        return new Registo(lsn, 0, "a", "arquivo", "registo " + lsn);
    }

    private static String line(long lsn) {
        return record(lsn).toLogLine() + "\n";
    }

    private static List<Long> lsns(List<Registo> records) {
        return records.stream().map(r -> r.lsn).toList();
    }
}
