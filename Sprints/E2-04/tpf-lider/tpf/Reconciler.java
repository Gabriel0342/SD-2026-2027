package tpf;

import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/** Runs bounded catalog reconciliation independently from Discord and the write path. */
final class Reconciler implements AutoCloseable {
    private final ScheduledExecutorService executor = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread thread = new Thread(r, "tpf-reconciler");
        thread.setDaemon(true);
        return thread;
    });

    Reconciler(LeaderBot leader) {
        executor.scheduleWithFixedDelay(leader::reconcileRound, Wire.RECONCILIACAO_MS,
                Wire.RECONCILIACAO_MS, TimeUnit.MILLISECONDS);
    }

    @Override public void close() {
        executor.shutdownNow();
    }
}
