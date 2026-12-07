package tpf;

import java.nio.charset.StandardCharsets;
import java.util.Base64;

/** Values and wire format shared by the leader and replica processes. */
public final class Wire {
    public static volatile int R = positiveInt("tpf.r", 3);
    public static final double ALFA = nonNegativeDouble("tpf.alfa", 1.0);
    public static final long PERIODO_HB_MS = positiveLong("tpf.periodo", 2_000);
    /** SUSPEITA after 3 missed heartbeats (3 x PERIODO_HB_MS), as in the specification. */
    public static final long SUSPEITA_MS = positiveLong("tpf.suspeita", 3 * PERIODO_HB_MS);
    /** MORTA after MORTA_MS without heartbeats: 30 s in the specification (Epic 2, "Temporização"). */
    public static final long MORTA_MS = positiveLong("tpf.morta", 30_000);
    public static final long TOKEN_VALIDADE_MS = positiveLong("tpf.tokenValidade", 600_000);
    public static final long ACK_TIMEOUT_MS = positiveLong("tpf.ackTimeout", 4_000);
    public static final int CHUNK_MAX_BYTES = positiveInt("tpf.chunkMax", 65_536);
    public static final int PAD_BYTES = positiveInt("tpf.pad", 4_096);
    public static final long SELAGEM_MS = positiveLong("tpf.selagem", 5_000);
    public static final long MARGEM_BYTES = positiveLong("tpf.margem", 65_536);
    public static final long RECONCILIACAO_MS = positiveLong("tpf.reconciliacao", 5_000);
    public static final long MANIFESTO_MS = positiveLong("tpf.manifesto", 60_000);
    public static final long ESPERA_MANIFESTO_MS = positiveLong("tpf.esperaManifesto", 10_000);
    public static final int REPARACOES_POR_RONDA = positiveInt("tpf.reparacoes", 20);
    public static final int DESAFIOS_POR_CHUNK = 8;
    public static final int DESAFIO_BYTES = 1_024;
    public static final int KEY_VERSION = 1;
    public static final int W_MIN = positiveInt("tpf.wMin", 2);
    public static final int MAX_RONDAS = positiveInt("tpf.maxRondas", 3);
    public static final long BACKOFF_MIN_MS = positiveLong("tpf.backoffMin", 1_000);
    public static final long BACKOFF_MAX_MS = positiveLong("tpf.backoffMax", 30_000);
    public static final String TOPICO_LIDER = "tpf-lider";
    public static final String TOPICO_CTL = "tpf-ctl";
    public static final int DEFAULT_PORT = positiveInt("tpf.porto", 8765);

    private Wire() { }

    public static String topicReplica(String id) { return "tpf-r-" + id; }

    public static void configureR(int value) {
        if (value <= 0) throw new IllegalArgumentException("R must be positive");
        R = value;
    }

    public static String b64(byte[] bytes) { return Base64.getEncoder().encodeToString(bytes); }
    public static byte[] unb64(String text) { return Base64.getDecoder().decode(text); }

    /** Splits protocol fields while preserving empty trailing fields. */
    public static String[] fields(String message) { return message.split(";", -1); }
    public static String text(byte[] bytes) { return new String(bytes, StandardCharsets.UTF_8); }

    /**
     * HB;<replica>;<hb>;<quota>;<usados>;<nChunks>;<versaoManifesto>, published by each replica every
     * PERIODO_HB_MS. hb is the instant (ms) the replica sent it: the leader subtracts it from the
     * arrival time to get the heartbeat's response time.
     */
    public record Hb(String replica, long hb, long quota, long usados, int nChunks, long versaoManifesto) {
        public String encode() {
            return "HB;" + replica + ";" + hb + ";" + quota + ";" + usados + ";" + nChunks + ";" + versaoManifesto;
        }
        public static Hb decode(String value) {
            String[] f = fields(value);
            require(f, "HB", 7);
            return new Hb(f[1], Long.parseLong(f[2]), Long.parseLong(f[3]), Long.parseLong(f[4]),
                    Integer.parseInt(f[5]), Long.parseLong(f[6]));
        }
    }

    public record Fetch(String pedido, String chunkId) {
        public String encode() { return "FETCH;" + pedido + ";" + chunkId; }
        public static Fetch decode(String value) {
            String[] f = fields(value);
            require(f, "FETCH", 3);
            return new Fetch(f[1], Wire.chunkId(f[2]));
        }
    }

    public record Data(String replica, String pedido, String chunkId, int versaoChave,
                       String salt, String nonce, String dados) {
        public String encode() {
            return "DATA;" + replica + ";" + pedido + ";" + chunkId + ";" + versaoChave
                    + ";" + salt + ";" + nonce + ";" + dados;
        }
        public static Data decode(String value) {
            String[] f = fields(value);
            require(f, "DATA", 8);
            return new Data(f[1], f[2], Wire.chunkId(f[3]), Integer.parseInt(f[4]), f[5], f[6], f[7]);
        }
    }

    public record Delete(String chunkId) {
        public String encode() { return "DELETE;" + chunkId; }
        public static Delete decode(String value) {
            String[] f = fields(value);
            require(f, "DELETE", 2);
            return new Delete(Wire.chunkId(f[1]));
        }
    }

    public record Manifesto(long versao, String chunkId, int versaoChave,
                           String salt, String nonce, String dados) {
        public String encode() {
            return "MANIFESTO;" + versao + ";" + chunkId + ";" + versaoChave + ";"
                    + salt + ";" + nonce + ";" + dados;
        }
        public static Manifesto decode(String value) {
            String[] f = fields(value);
            require(f, "MANIFESTO", 7);
            return new Manifesto(Long.parseLong(f[1]), Wire.chunkId(f[2]),
                    Integer.parseInt(f[3]), f[4], f[5], f[6]);
        }
    }

    public record ManifestoPedido(String pedido) {
        public String encode() { return "MANIFESTO?;" + pedido; }
        public static ManifestoPedido decode(String value) {
            String[] f = fields(value);
            require(f, "MANIFESTO?", 2);
            return new ManifestoPedido(f[1]);
        }
    }

    public record InventarioPedido(String pedido) {
        public String encode() { return "INVENTARIO?;" + pedido; }
        public static InventarioPedido decode(String value) {
            String[] f = fields(value);
            require(f, "INVENTARIO?", 2);
            return new InventarioPedido(f[1]);
        }
    }

    public record Inventario(String replica, String pedido, java.util.List<String> chunkIds) {
        public String encode() {
            return "INVENTARIO;" + replica + ";" + pedido + ";" + chunkIds.size() + ";"
                    + String.join(",", chunkIds);
        }
        public static Inventario decode(String value) {
            String[] f = fields(value);
            require(f, "INVENTARIO", 5);
            int count = Integer.parseInt(f[3]);
            java.util.List<String> ids = f[4].isEmpty() ? java.util.List.of()
                    : java.util.Arrays.stream(f[4].split(",", -1)).map(Wire::chunkId).toList();
            if (count != ids.size()) throw new IllegalArgumentException("inventory count mismatch");
            return new Inventario(f[1], f[2], ids);
        }
    }

    public record PossePedido(String pedido, String chunkId, long inicio, int comprimento, String nonce) {
        public String encode() {
            return "POSSE?;" + pedido + ";" + chunkId + ";" + inicio + ";" + comprimento + ";" + nonce;
        }
        public static PossePedido decode(String value) {
            String[] f = fields(value);
            require(f, "POSSE?", 6);
            return new PossePedido(f[1], Wire.chunkId(f[2]), Long.parseLong(f[3]), Integer.parseInt(f[4]), f[5]);
        }
    }

    public record Posse(String replica, String pedido, String hash) {
        public String encode() { return "POSSE;" + replica + ";" + pedido + ";" + hash; }
        public static Posse decode(String value) {
            String[] f = fields(value);
            require(f, "POSSE", 4);
            return new Posse(f[1], f[2], f[3]);
        }
    }

    private static void require(String[] fields, String type, int count) {
        if (fields.length != count || !fields[0].equals(type))
            throw new IllegalArgumentException("malformed " + type + " message");
    }

    private static String chunkId(String id) {
        if (!id.matches("[0-9a-f]{64}")) throw new IllegalArgumentException("invalid chunk id");
        return id;
    }

    private static int positiveInt(String name, int fallback) {
        long value = positiveLong(name, fallback);
        if (value > Integer.MAX_VALUE) throw new IllegalArgumentException("-D" + name + " is too large");
        return (int) value;
    }
    private static long positiveLong(String name, long fallback) {
        String value = System.getProperty(name);
        if (value == null || value.isBlank()) return fallback;
        long parsed = Long.parseLong(value.trim());
        if (parsed <= 0) throw new IllegalArgumentException("-D" + name + " must be positive");
        return parsed;
    }
    private static double nonNegativeDouble(String name, double fallback) {
        String raw = System.getProperty(name);
        double value = raw == null || raw.isBlank() ? fallback : Double.parseDouble(raw.trim());
        if (!Double.isFinite(value) || value < 0) throw new IllegalArgumentException("-D" + name + " must be non-negative");
        return value;
    }
}
