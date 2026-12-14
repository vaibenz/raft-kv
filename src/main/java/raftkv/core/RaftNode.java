package raftkv.core;

import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import raftkv.core.Buggify.Site;
import raftkv.core.EventLoop.Cancellable;
import raftkv.core.Message.AppendEntries;
import raftkv.core.Message.AppendReply;
import raftkv.core.Message.InstallSnapshot;
import raftkv.core.Message.SnapshotReply;
import raftkv.core.Message.RequestVote;
import raftkv.core.Message.VoteReply;
import raftkv.storage.Storage;
import raftkv.transport.Transport;
import raftkv.transport.TransportFactory;

/**
 * One member of a Raft cluster (Ongaro and Ousterhout, "In Search of an Understandable Consensus Algorithm").
 *
 * <p><b>Threading model.</b> Every piece of Raft state is owned by a single {@link EventLoop}. Messages,
 * timers and client calls are all turned into tasks on that loop, so the protocol logic is written as
 * plain sequential code with no locks, and there is no possibility of two handlers interleaving. The node
 * reads time only from its loop and draws randomness only from the {@link Random} it is given, which is what
 * lets the simulator run a whole cluster deterministically from one seed.
 *
 * <p>Implemented: leader election with randomized timeouts and PreVote, log replication with conflict backtracking and
 * pipelining, the commit rule for current term entries, a leader no-op on election, group commit (one fsync
 * per batch of client writes), linearizable reads via ReadIndex, and log compaction with snapshots
 * (InstallSnapshot for followers that fall behind the compacted log).
 */
public final class RaftNode {
    public enum Role { FOLLOWER, CANDIDATE, LEADER }

    /** A thread safe snapshot of the node's state, for monitoring and tests. */
    public record Status(String id, Role role, long term, String leaderId, long commitIndex, long lastApplied,
                         long lastLogIndex, long snapshotIndex, int pendingReads) {}

    private record PendingWrite(long term, CompletableFuture<byte[]> future) {}

    private static final class PendingRead {
        final CompletableFuture<Void> future = new CompletableFuture<>();
        long readIndex = -1; // -1 until this leader has committed an entry in its own term
        long round;
    }

    /** Set -Draftkv.groupCommit=false to fsync and replicate every write on its own, for comparison. */
    /**
     * Largest command {@link #propose} takes: 63 MiB, a MiB under the TCP transport's 64 MiB frame, which leaves
     * room for the AppendEntries fields around it, a node id of the longest kind included. An entry is sent alone
     * when it is over the batch byte budget, but one over the frame was dropped by the transport every time, so
     * once the leader had it in its log no follower ever got it, nothing after it could commit, and the cluster
     * took no more writes until that leader went away.
     */
    public static final int MAX_COMMAND_BYTES = (64 << 20) - (1 << 20);

    private static final boolean GROUP_COMMIT = !"false".equals(System.getProperty("raftkv.groupCommit"));

    private final String id;
    private final List<String> peers;
    private final Set<String> peerSet;
    private final Storage storage;
    private final StateMachine stateMachine;
    private final RaftConfig config;
    private final Listener listener;
    private final TransportFactory transportFactory;
    private final EventLoop loop;
    private final Random random;

    private Transport transport;
    private volatile boolean running;
    private volatile Status status;

    // Volatile Raft state (owned by the loop thread)
    private Role role = Role.FOLLOWER;
    private String leaderId;
    private long commitIndex;
    private long lastApplied;

    // Candidate state
    private final Set<String> votes = new HashSet<>();
    private final Set<String> preVotes = new HashSet<>();
    private boolean preVoting;
    /**
     * Numbers this node's PreVote rounds. A grant counts only in the round whose probe it answers: grants were
     * matched by sender alone, so a grant of an earlier round that arrived after a new round began was counted in
     * the new one, though the peer may since have heard from a leader and would now refuse.
     */
    private long preVoteRound;
    private long lastHeardFromLeader = Long.MIN_VALUE / 2; // monotonic ms

    // Leader state
    private final Map<String, Long> nextIndex = new HashMap<>();
    private final Map<String, Long> matchIndex = new HashMap<>();
    private final Map<String, Long> ackedRound = new HashMap<>();
    private final Map<String, Long> snapshotSentAt = new HashMap<>(); // throttles resending a large snapshot
    private long round;       // heartbeat round, for ReadIndex
    private long syncedIndex; // highest index durable on this leader's own disk
    private boolean flushScheduled;
    private final TreeMap<Long, PendingWrite> pendingWrites = new TreeMap<>();
    private final List<PendingRead> pendingReads = new ArrayList<>();
    /** Client futures whose task is queued on the loop or running: stop() must not leave them hanging. */
    private final Set<CompletableFuture<?>> submitted = java.util.concurrent.ConcurrentHashMap.newKeySet();

    private Cancellable electionTimer;
    private Cancellable heartbeatTimer;

    /** A node on its own thread with the real clock. */
    public RaftNode(String id, List<String> peers, Storage storage, StateMachine stateMachine, RaftConfig config,
                    Listener listener, TransportFactory transportFactory) {
        this(id, peers, storage, stateMachine, config, listener, transportFactory, new ThreadEventLoop("raft-" + id),
                new Random(id.hashCode() ^ System.nanoTime()));
    }

    /** A node driven by the given loop and random source, as the simulator does. */
    public RaftNode(String id, List<String> peers, Storage storage, StateMachine stateMachine, RaftConfig config,
                    Listener listener, TransportFactory transportFactory, EventLoop loop, Random random) {
        this.id = id;
        this.peers = List.copyOf(peers);
        this.peerSet = Set.copyOf(this.peers);
        // Quorums are counted by walking the peer list, so a repeated peer would count once per listing: with
        // n2 listed four times in a five node cluster, n2's acknowledgement alone would commit an entry. Listing
        // ourselves would make the cluster look one node larger than it is.
        if (peerSet.size() != this.peers.size()) throw new IllegalArgumentException("peer listed twice: " + peers);
        if (peerSet.contains(id)) throw new IllegalArgumentException("node " + id + " is in its own peer list");
        this.storage = storage;
        this.stateMachine = stateMachine;
        this.config = config;
        this.listener = listener;
        this.transportFactory = transportFactory;
        this.loop = loop;
        this.random = random;
        publish();
    }

    // ------------------------------------------------------------------ lifecycle

    public void start() {
        running = true;
        transport = transportFactory.connect(id, this::receive);
        run(() -> {
            recover();
            resetElectionTimer();
        });
    }

    /** Stops the node abruptly, as a crash would: nothing in flight is finished. */
    /**
     * Brings the state machine and the log into line after a restart. A durable state machine may be ahead of the
     * log's snapshot if the node crashed between the two steps of a compaction or a snapshot install (the machine
     * always goes first); finishing the second step here makes the log start where the machine's state ends.
     * The log after that point is replayed as it is committed.
     *
     * <p>A machine behind the log's snapshot gets the snapshot's image: the log no longer holds the entries in
     * between. An in memory machine is always behind (it keeps nothing of its own). A durable one is behind when the
     * in memory engine ran on its data directory since it last flushed and compacted the log into a snapshot image:
     * only a machine with nothing durable used to get the image, so the LSM came back at its older position, skipped
     * every write between it and the snapshot, and served that state as current.
     */
    private void recover() {
        long durable = stateMachine.durableIndex();
        if (durable > storage.snapshotIndex()) storage.installSnapshot(durable, stateMachine.durableTerm(), new byte[0]);
        if (durable < storage.snapshotIndex())
            stateMachine.restore(storage.snapshotData(), storage.snapshotIndex(), storage.snapshotTerm());
        commitIndex = lastApplied = storage.snapshotIndex();
    }

    public void stop() {
        running = false;
        loop.shutdown();
        if (transport != null) transport.close();
        failPending(new NotLeaderException(null));
        // Tasks still queued were dropped with the loop, and a storage failure can stop the node in the middle
        // of the very task that would have registered its future. Either way nobody would ever complete them.
        for (CompletableFuture<?> f : submitted) f.completeExceptionally(new NotLeaderException(null));
        submitted.clear();
    }

    public String id() {
        return id;
    }

    /** False once the node has been stopped, including when it stopped itself after a storage failure. */
    public boolean isRunning() {
        return running;
    }

    public Status status() {
        return status;
    }

    // ------------------------------------------------------------------ client API (any thread)

    /**
     * Appends a command to the replicated log. Completes with the state machine's result once committed. Throws
     * for an empty command or one over {@link #MAX_COMMAND_BYTES}.
     */
    public CompletableFuture<byte[]> propose(byte[] command) {
        if (command.length == 0) throw new IllegalArgumentException("empty commands are reserved for no-ops");
        if (command.length > MAX_COMMAND_BYTES) {
            throw new IllegalArgumentException("a " + command.length + " byte command is over the "
                    + MAX_COMMAND_BYTES + " byte limit, and could never be replicated");
        }
        CompletableFuture<byte[]> f = new CompletableFuture<>();
        submit(f, () -> {
            if (role != Role.LEADER) {
                f.completeExceptionally(new NotLeaderException(leaderId));
                return;
            }
            appendLocal(new LogEntry(storage.term(), command));
            pendingWrites.put(storage.lastIndex(), new PendingWrite(storage.term(), f));
        });
        return f;
    }

    /**
     * ReadIndex: completes when it is safe to read the state machine linearizably. The leader records its
     * commit index, confirms with a majority that it is still the leader, and waits until that index has been
     * applied. This avoids writing reads to the log while never returning stale data from a deposed leader.
     */
    public CompletableFuture<Void> readBarrier() {
        PendingRead read = new PendingRead();
        submit(read.future, () -> {
            if (role != Role.LEADER) {
                read.future.completeExceptionally(new NotLeaderException(leaderId));
                return;
            }
            pendingReads.add(read);
            serviceReads();
        });
        return read.future;
    }

    // ------------------------------------------------------------------ event loop plumbing

    /** Entry point for the transport. Runs on a network thread, so it just enqueues. */
    public void receive(Message m) {
        if (running) run(() -> handle(m));
    }

    private void run(Runnable task) {
        loop.execute(() -> safely(task)); // dropped if the node is stopped, as a crashed process would
    }

    private void submit(CompletableFuture<?> f, Runnable task) {
        submitted.add(f);
        boolean queued = running && loop.execute(() -> {
            try {
                safely(task);
            } finally {
                submitted.remove(f);
                if (!running) f.completeExceptionally(new NotLeaderException(null)); // no-op if already done
            }
        });
        if (!queued) {
            submitted.remove(f);
            f.completeExceptionally(new NotLeaderException(null));
        }
    }

    private void safely(Runnable task) {
        if (!running) return;
        try {
            task.run();
        } catch (UncheckedIOException e) {
            System.err.println(id + ": storage failure, stopping: " + e);
            stop(); // fail stop: a node that cannot persist must not vote or ack
        } catch (RuntimeException e) {
            System.err.println(id + ": unexpected error: " + e);
            e.printStackTrace();
            listener.onError(id, e);
        }
        publish();
    }

    private void publish() {
        status = new Status(id, role, storage.term(), leaderId, commitIndex, lastApplied, storage.lastIndex(),
                storage.snapshotIndex(), pendingReads.size());
    }

    private void send(String to, Message m) {
        transport.send(to, m);
    }

    private long now() {
        return loop.nowMillis();
    }

    private int quorum() {
        return (peers.size() + 1) / 2 + 1;
    }

    // ------------------------------------------------------------------ message handling

    private void handle(Message m) {
        // Only the configured peers take part. A node from another cluster, or one started with a different
        // --cluster list, would otherwise have its granted votes counted towards our quorum, and its
        // AppendEntries could make this node a follower of a leader that is not in the cluster at all.
        if (!peerSet.contains(m.from())) return;
        // Raft rule: a higher term always wins. A PreVote probe carries a hypothetical term, so it is exempt.
        boolean probe = m instanceof RequestVote rv && rv.preVote();
        if (!probe && m.term() > storage.term()) stepDown(m.term(), null);
        switch (m) {
            case RequestVote rv -> onRequestVote(rv);
            case VoteReply vr -> onVoteReply(vr);
            case AppendEntries ae -> onAppendEntries(ae);
            case AppendReply ar -> onAppendReply(ar);
            case InstallSnapshot is -> onInstallSnapshot(is);
            case SnapshotReply sr -> onSnapshotReply(sr);
        }
    }

    private void stepDown(long newTerm, String newLeader) {
        if (newTerm > storage.term()) storage.setTermAndVote(newTerm, null);
        boolean wasLeader = role == Role.LEADER;
        role = Role.FOLLOWER;
        leaderId = newLeader;
        // A PreVote in progress is over: its probes asked about a term that is now past (or a leader showed up), so
        // a grant still on its way must not start an election, least of all right after we voted for someone else.
        preVoting = false;
        if (heartbeatTimer != null) {
            heartbeatTimer.cancel();
            heartbeatTimer = null;
        }
        // In flight writes may still commit under the next leader, so clients must retry with the same
        // request id; the state machine deduplicates them.
        if (wasLeader) failPending(new NotLeaderException(null));
        resetElectionTimer();
    }

    private void failPending(RuntimeException e) {
        pendingWrites.values().forEach(p -> p.future.completeExceptionally(e));
        pendingWrites.clear();
        pendingReads.forEach(r -> r.future.completeExceptionally(e));
        pendingReads.clear();
    }

    // ------------------------------------------------------------------ elections

    private void resetElectionTimer() {
        if (electionTimer != null) electionTimer.cancel();
        int timeout = config.electionMinMs() + random.nextInt(config.electionMaxMs() - config.electionMinMs());
        electionTimer = loop.schedule(() -> safely(this::startPreVote), timeout);
    }

    /**
     * PreVote: before disrupting the cluster with a new term, ask whether a majority would vote for us. Peers
     * that heard from a live leader recently say no. Without this, a node that was partitioned away or just
     * restarted would bump the term on rejoining and force the healthy leader to step down.
     */
    private void startPreVote() {
        if (role == Role.LEADER) return;
        preVoting = true;
        preVoteRound++;
        preVotes.clear();
        preVotes.add(id);
        resetElectionTimer();
        if (preVotes.size() >= quorum()) {
            startElection();
            return;
        }
        RequestVote probe = new RequestVote(storage.term() + 1, id, storage.lastIndex(), storage.lastTerm(), true,
                preVoteRound);
        for (String p : peers) send(p, probe);
    }

    private void startElection() {
        if (role == Role.LEADER) return;
        preVoting = false;
        long term = storage.term() + 1;
        storage.setTermAndVote(term, id); // durable before asking anyone else
        role = Role.CANDIDATE;
        leaderId = null;
        votes.clear();
        votes.add(id);
        resetElectionTimer(); // a split vote times out and retries with a new random timeout
        if (votes.size() >= quorum()) {
            becomeLeader();
            return;
        }
        RequestVote rv = new RequestVote(term, id, storage.lastIndex(), storage.lastTerm(), false);
        for (String p : peers) send(p, rv);
    }

    private void onRequestVote(RequestVote rv) {
        // Election restriction (section 5.4.1): only vote for a candidate whose log is at least as up to
        // date as ours, so any elected leader already holds every committed entry.
        boolean upToDate = rv.lastLogTerm() > storage.lastTerm()
                || (rv.lastLogTerm() == storage.lastTerm() && rv.lastLogIndex() >= storage.lastIndex())
                || Mutation.is(Mutation.NO_ELECTION_RESTRICTION);
        if (rv.preVote()) {
            boolean leaderAlive = role == Role.LEADER || now() - lastHeardFromLeader < config.electionMinMs();
            boolean grant = rv.term() > storage.term() && upToDate && !leaderAlive;
            send(rv.from(), new VoteReply(storage.term(), id, grant, true, rv.round()));
            return;
        }
        boolean granted = false;
        if (rv.term() == storage.term()) {
            String voted = storage.votedFor();
            if ((voted == null || voted.equals(rv.from())) && upToDate) {
                if (voted == null) storage.setTermAndVote(rv.term(), rv.from());
                granted = true;
                resetElectionTimer();
            }
        }
        send(rv.from(), new VoteReply(storage.term(), id, granted, false));
    }

    private void onVoteReply(VoteReply vr) {
        if (vr.preVote()) {
            if (preVoting && role != Role.LEADER && vr.granted() && vr.round() == preVoteRound) {
                preVotes.add(vr.from());
                if (preVotes.size() >= quorum()) startElection();
            }
            return;
        }
        if (role != Role.CANDIDATE || vr.term() != storage.term() || !vr.granted()) return;
        votes.add(vr.from());
        if (votes.size() >= quorum()) becomeLeader();
    }

    private void becomeLeader() {
        role = Role.LEADER;
        leaderId = id;
        preVoting = false;
        if (electionTimer != null) electionTimer.cancel();
        storage.sync();
        syncedIndex = storage.lastIndex();
        long next = storage.lastIndex() + 1;
        for (String p : peers) {
            nextIndex.put(p, next);
            matchIndex.put(p, 0L);
            ackedRound.put(p, 0L);
        }
        listener.onLeader(id, storage.term());
        // A leader may only count replicas for entries of its own term (section 5.4.2). Appending a no-op
        // immediately lets earlier entries commit and gives ReadIndex a current term commit to anchor on.
        long term = storage.term();
        if (Buggify.fire(Site.LATE_NOOP, 0.5)) { // legal: the no-op is an optimisation, not a safety rule
            loop.schedule(() -> safely(() -> {
                if (role == Role.LEADER && storage.term() == term) appendLocal(new LogEntry(term, new byte[0]));
            }), 1 + random.nextInt(config.heartbeatMs() * 3));
        } else {
            appendLocal(new LogEntry(term, new byte[0]));
        }
        heartbeatTimer = loop.scheduleAtFixedRate(() -> safely(this::heartbeat), config.heartbeatMs(),
                config.heartbeatMs());
    }

    // ------------------------------------------------------------------ replication (leader side)

    private void appendLocal(LogEntry entry) {
        storage.append(List.of(entry));
        if (!GROUP_COMMIT) {
            flush();
            return;
        }
        if (!flushScheduled) { // group commit: every write queued before the flush shares one fsync
            flushScheduled = true;
            if (Buggify.fire(Site.LATE_FLUSH, 0.3)) loop.schedule(() -> safely(this::flush), 1 + random.nextInt(10));
            else run(this::flush);
        }
    }

    private void flush() {
        flushScheduled = false;
        if (role != Role.LEADER) return;
        storage.sync();
        syncedIndex = storage.lastIndex();
        for (String p : peers) sendAppend(p);
        advanceCommitIndex();
    }

    private void heartbeat() {
        if (role != Role.LEADER || Buggify.fire(Site.SKIPPED_HEARTBEAT, 0.3)) return;
        round++;
        for (String p : peers) sendAppend(p);
    }

    private void sendAppend(String peer) {
        long next = nextIndex.get(peer);
        if (next <= storage.snapshotIndex()) { // the entries it needs are gone: send the snapshot instead
            sendSnapshot(peer);
            return;
        }
        long prev = next - 1;
        int batch = Buggify.fire(Site.TINY_APPEND_BATCH, 0.5) ? 1 : config.maxBatch();
        long last = Math.min(syncedIndex, prev + batch); // only ship entries that are durable here
        List<LogEntry> entries = last >= next ? withinBytes(storage.slice(next, last + 1)) : List.of();
        last = prev + entries.size();
        send(peer, new AppendEntries(storage.term(), id, prev, storage.termAt(prev), entries, commitIndex, round));
        // Pipelining: assume success and keep streaming. A lost or rejected batch is corrected by the reply.
        if (!entries.isEmpty()) nextIndex.put(peer, last + 1);
    }

    /**
     * The longest prefix whose commands fit in {@code maxBatchBytes}, but always at least one entry. Counting
     * entries alone let 512 values of 1 MiB make a frame the peer's transport refuses, so a lagging follower
     * could never catch up.
     */
    private List<LogEntry> withinBytes(List<LogEntry> entries) {
        long bytes = 0;
        for (int i = 0; i < entries.size(); i++) {
            bytes += entries.get(i).command().length;
            if (i > 0 && bytes > config.maxBatchBytes()) return entries.subList(0, i);
        }
        return entries;
    }

    private void onAppendReply(AppendReply r) {
        if (role != Role.LEADER || r.term() != storage.term()) return;
        ackedRound.merge(r.from(), r.round(), Math::max);
        if (r.success()) {
            long match = matchIndex.merge(r.from(), r.matchIndex(), Math::max);
            if (nextIndex.get(r.from()) <= match) nextIndex.put(r.from(), match + 1);
            advanceCommitIndex();
            if (nextIndex.get(r.from()) <= syncedIndex) sendAppend(r.from()); // still behind: keep going
        } else {
            long next = r.conflictIndex();
            if (r.conflictTerm() > 0) {
                long lastOfTerm = lastIndexOfTerm(r.conflictTerm());
                if (lastOfTerm > 0) next = lastOfTerm + 1;
            }
            next = Math.max(next, matchIndex.get(r.from()) + 1);
            next = Math.max(1, Math.min(next, storage.lastIndex() + 1));
            nextIndex.put(r.from(), next);
            sendAppend(r.from());
        }
        serviceReads();
    }

    /** Sends an image of the state machine as of the last applied entry, which is at or past the snapshot. */
    private void sendSnapshot(String peer) {
        long last = snapshotSentAt.getOrDefault(peer, Long.MIN_VALUE / 2);
        if (now() - last < config.electionMinMs()) return; // one is probably still in flight
        snapshotSentAt.put(peer, now());
        send(peer, new InstallSnapshot(storage.term(), id, lastApplied, storage.termAt(lastApplied),
                stateMachine.snapshot(), round));
    }

    private void onSnapshotReply(SnapshotReply r) {
        if (role != Role.LEADER || r.term() != storage.term()) return;
        ackedRound.merge(r.from(), r.round(), Math::max);
        snapshotSentAt.remove(r.from());
        long match = matchIndex.merge(r.from(), r.lastIndex(), Math::max);
        if (nextIndex.get(r.from()) <= match) nextIndex.put(r.from(), match + 1);
        advanceCommitIndex();
        if (nextIndex.get(r.from()) <= syncedIndex) sendAppend(r.from());
        serviceReads();
    }

    private long lastIndexOfTerm(long term) {
        long floor = storage.snapshotIndex(); // termAt is only defined down to the snapshot
        long i = storage.lastIndex();
        while (i > floor && storage.termAt(i) > term) i--;
        return i > 0 && storage.termAt(i) == term ? i : 0;
    }

    private void advanceCommitIndex() {
        long term = storage.term();
        for (long n = syncedIndex; n > commitIndex; n--) {
            long t = storage.termAt(n);
            if (t < term && !Mutation.is(Mutation.COMMIT_OLD_TERM)) break; // never count replicas for old terms
            int replicas = 1;
            for (String p : peers) if (matchIndex.get(p) >= n) replicas++;
            if (replicas >= quorum()) {
                commitIndex = n;
                applyCommitted();
                break;
            }
        }
    }

    // ------------------------------------------------------------------ replication (follower side)

    private void onAppendEntries(AppendEntries ae) {
        long term = storage.term();
        if (ae.term() < term) {
            // Round 0, not the message's round: this refusal carries our term, which may be the sender's current
            // term if it was elected again after a restart, and its new incarnation must not count a round number
            // from before the restart as a confirmation of its leadership (see onAppendReply and ReadIndex).
            send(ae.from(), new AppendReply(term, id, false, 0, 0, 0, 0));
            return;
        }
        if (role != Role.FOLLOWER) stepDown(term, ae.from());
        leaderId = ae.from();
        preVoting = false;
        lastHeardFromLeader = now();
        resetElectionTimer();

        long prev = ae.prevLogIndex(), prevTerm = ae.prevLogTerm();
        List<LogEntry> entries = ae.entries();
        long snap = storage.snapshotIndex();
        if (prev < snap) {
            // Everything up to the snapshot is committed, so it matches the leader: skip that part.
            long skip = snap - prev;
            if (skip >= entries.size()) {
                send(ae.from(), new AppendReply(term, id, true, prev + entries.size(), 0, 0, ae.round()));
                return;
            }
            entries = entries.subList((int) skip, entries.size());
            prev = snap;
            prevTerm = storage.snapshotTerm();
        }
        if (prev > storage.lastIndex()) {
            send(ae.from(), new AppendReply(term, id, false, 0, storage.lastIndex() + 1, 0, ae.round()));
            return;
        }
        if (storage.termAt(prev) != prevTerm) {
            long conflictTerm = storage.termAt(prev);
            long first = prev;
            while (first > snap + 1 && storage.termAt(first - 1) == conflictTerm) first--;
            send(ae.from(), new AppendReply(term, id, false, 0, first, conflictTerm, ae.round()));
            return;
        }

        // Skip entries we already have; truncate only at a real conflict. Never truncate on a merely shorter
        // (possibly stale, reordered) message, or we could delete entries that were already acknowledged.
        int i = 0;
        for (; i < entries.size(); i++) {
            long idx = prev + 1 + i;
            if (idx > storage.lastIndex()) break;
            if (storage.termAt(idx) != entries.get(i).term()) {
                storage.truncateFrom(idx);
                break;
            }
        }
        if (i < entries.size()) storage.append(entries.subList(i, entries.size()));
        if (!Mutation.is(Mutation.ACK_BEFORE_SYNC)) storage.sync(); // durable before we acknowledge

        long lastNew = prev + entries.size();
        long newCommit = Math.min(ae.leaderCommit(), lastNew); // only entries known to match the leader's log
        if (newCommit > commitIndex) {
            commitIndex = newCommit;
            applyCommitted();
        }
        send(ae.from(), new AppendReply(term, id, true, lastNew, 0, 0, ae.round()));
    }

    private void onInstallSnapshot(InstallSnapshot s) {
        long term = storage.term();
        if (s.term() < term) {
            send(s.from(), new SnapshotReply(term, id, 0, 0)); // round 0, as in onAppendEntries
            return;
        }
        if (role != Role.FOLLOWER) stepDown(term, s.from());
        leaderId = s.from();
        preVoting = false;
        lastHeardFromLeader = now();
        resetElectionTimer();
        if (s.lastIndex() > commitIndex) { // otherwise everything in it is already committed here
            // The state machine first, then the log: see recover(). Both are durable before we acknowledge.
            stateMachine.restore(s.data(), s.lastIndex(), s.lastTerm());
            byte[] keep = stateMachine.durableIndex() > 0 ? new byte[0] : s.data();
            storage.installSnapshot(s.lastIndex(), s.lastTerm(), keep);
            commitIndex = lastApplied = s.lastIndex();
            listener.onSnapshot(id, s.lastIndex(), s.lastTerm(), true);
        }
        send(s.from(), new SnapshotReply(term, id, s.lastIndex(), s.round()));
    }

    // ------------------------------------------------------------------ applying and reads

    private void applyCommitted() {
        long target = commitIndex;
        if (target - lastApplied > 1 && Buggify.fire(Site.PARTIAL_APPLY, 0.3)) {
            target = lastApplied + 1 + random.nextInt((int) Math.min(target - lastApplied - 1, 64));
            run(this::applyCommitted); // the rest is applied by a later task, as a slow state machine would
        }
        while (lastApplied < target) {
            lastApplied++;
            LogEntry e = storage.get(lastApplied);
            byte[] result = e.isNoop() ? new byte[0] : stateMachine.apply(lastApplied, e.term(), e.command());
            listener.onApply(id, lastApplied, e.term(), e.command());
            PendingWrite p = pendingWrites.remove(lastApplied);
            if (p != null) {
                if (p.term() == e.term()) p.future().complete(result);
                else p.future().completeExceptionally(new NotLeaderException(leaderId));
            }
        }
        maybeSnapshot();
        serviceReads();
    }

    /** Compacts the log once enough has been applied since the last snapshot. */
    private void maybeSnapshot() {
        long snap = storage.snapshotIndex();
        if (lastApplied - snap < config.snapshotThreshold()) return;
        long t = storage.termAt(lastApplied);
        storage.compact(lastApplied, t, stateMachine.checkpoint(lastApplied, t));
        listener.onSnapshot(id, lastApplied, t, false);
    }

    private void serviceReads() {
        if (role != Role.LEADER || pendingReads.isEmpty()) return;
        boolean committedInTerm = storage.termAt(commitIndex) == storage.term();
        boolean needRound = false;
        Iterator<PendingRead> it = pendingReads.iterator();
        while (it.hasNext()) {
            PendingRead r = it.next();
            // Given up on by the caller, such as an HTTP read that timed out and was answered 503. A leader cut off
            // from the majority never confirms a round, so it used to keep every such read until the partition
            // healed: a client retrying through a long partition grew this list, and the scan below, without end.
            if (r.future.isDone()) {
                it.remove();
                continue;
            }
            if (r.readIndex < 0) {
                if (!committedInTerm) continue;
                r.readIndex = commitIndex;
                if (!needRound) round++;
                needRound = true;
                r.round = round; // reads arriving together share one confirmation round
                continue;
            }
            if (lastApplied >= r.readIndex && roundConfirmed(r.round)) {
                r.future.complete(null);
                it.remove();
            }
        }
        if (needRound) {
            if (Buggify.fire(Site.SLOW_READ_ROUND, 0.3)) {
                loop.schedule(() -> safely(() -> {
                    if (role == Role.LEADER) for (String p : peers) sendAppend(p);
                }), 1 + random.nextInt(20));
            } else {
                for (String p : peers) sendAppend(p);
            }
            if (peers.isEmpty()) serviceReads();
        }
    }

    private boolean roundConfirmed(long r) {
        if (Mutation.is(Mutation.READ_WITHOUT_QUORUM)) return true;
        int acks = 1;
        for (String p : peers) if (ackedRound.get(p) >= r) acks++;
        return acks >= quorum();
    }
}
