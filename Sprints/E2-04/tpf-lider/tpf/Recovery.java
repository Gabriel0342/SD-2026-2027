package tpf;

import java.io.IOException;
import java.security.GeneralSecurityException;
import java.util.List;

/** Recovery entry points for range reads and leader reconstruction. */
public final class Recovery {
    private final LeaderBot leader;

    Recovery(LeaderBot leader) {
        this.leader = leader;
    }

    public List<Registo> recuperar(long lsnDe, long lsnAte) throws Exception {
        return leader.recoverRange(lsnDe, lsnAte);
    }

    public void recuperarTudo() throws IOException, GeneralSecurityException, InterruptedException {
        leader.recoverEverything();
    }
}
