package tpf;

/**
 * Tracks one replica: its liveness, from the arrival time of its last heartbeat, and the
 * response time of its last heartbeats, which orders the replicas a chunk is read from.
 */
final class HeartbeatMonitor {
    enum State { VIVA, SUSPEITA, MORTA }

    /** Number of recent heartbeats whose response times are averaged. */
    static final int RESPONSE_SAMPLES = 5;

    /** Arrival time (leader clock) of the last heartbeat; 0 before the first one. */
    private long ultimoHb;
    /** Response times of the last RESPONSE_SAMPLES heartbeats, as a ring buffer. */
    private final long[] responseTimes = new long[RESPONSE_SAMPLES];
    private int samples;
    private int nextSample;

    /**
     * Records a heartbeat whose <hb> field is hb, the instant the replica sent it.
     * Its response time is the time it took to reach the leader: arrival - hb.
     */
    synchronized State onHeartbeat(long hb) {
        long arrival = System.currentTimeMillis();
        ultimoHb = arrival;
        // A replica clock slightly ahead of the leader's would give a negative time: count it as 0.
        responseTimes[nextSample] = Math.max(0, arrival - hb);
        nextSample = (nextSample + 1) % RESPONSE_SAMPLES;
        samples = Math.min(samples + 1, RESPONSE_SAMPLES);
        return State.VIVA;
    }

    /** VIVA, SUSPEITA after SUSPEITA_MS without heartbeats, MORTA after MORTA_MS (or before the first). */
    synchronized State estado(long agora) {
        if (ultimoHb == 0 || agora - ultimoHb >= Wire.MORTA_MS) return State.MORTA;
        if (agora - ultimoHb >= Wire.SUSPEITA_MS) return State.SUSPEITA;
        return State.VIVA;
    }

    synchronized long lastHeartbeat() { return ultimoHb; }

    /** Average response time of the last heartbeats in ms; Long.MAX_VALUE before the first heartbeat. */
    synchronized long responseTimeMs() {
        if (samples == 0) return Long.MAX_VALUE;
        long sum = 0;
        for (int i = 0; i < samples; i++) sum += responseTimes[i];
        return sum / samples;
    }
}
