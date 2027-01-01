package raftkv;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import raftkv.core.Message;
import raftkv.core.NotLeaderException;
import raftkv.core.RaftConfig;
import raftkv.core.RaftNode;
import raftkv.kv.KvStateMachine;
import raftkv.transport.Transport;

/** Scenario tests for the core protocol on a five node simulated cluster. */
public class RaftTest {
    private static String value(Cluster c, String node, String key) {
        byte[] v = c.machine(node).get(key);
        return v == null ? null : new String(v);
    }

    @Test
    public void refusesARepeatedPeerOrItselfAsAPeer() {
        for (List<String> bad : List.of(List.of("n2", "n2", "n2", "n2"), List.of("n1", "n2", "n3"))) {
            try {
                new RaftNode("n1", bad, null, null, RaftConfig.fast(), raftkv.core.Listener.NONE, null, null, null);
                throw new AssertionError("accepted peers " + bad);
            } catch (IllegalArgumentException expected) {
                Check.isTrue(expected.getMessage() != null, "message for " + bad);
            }
        }
    }

    @Test
    public void refusesTimingThatCannotWork() {
        int max = Integer.MAX_VALUE;
        for (int[] bad : new int[][] {
                {100, 200, 0}, {100, 200, -5}, // no heartbeat interval at all
                {100, 200, max / 2 + 1},       // heartbeat * 2 wrapped negative, so 100 ms looked long enough
                {max - 1, max, 800_000_000},   // the first heartbeat's stagger, heartbeat * 3, overflows an int
                {100, 100, 10}, {30, 200, 15}}) {
            try {
                new RaftConfig(bad[0], bad[1], bad[2], 1);
                throw new AssertionError("accepted " + java.util.Arrays.toString(bad));
            } catch (IllegalArgumentException expected) {
                Check.isTrue(expected.getMessage() != null, "message");
            }
        }
        new RaftConfig(31, 32, 15, 1); // the tightest timing that is still valid
        new RaftConfig(max - 1, max, max / 3, 1);
    }

    @Test
    public void electsExactlyOneLeader() {
        try (Cluster c = new Cluster(5, 1)) {
            RaftNode leader = c.awaitLeader(2000);
            Check.sleep(300); // let followers settle and observe the leader
            long leaders = c.statuses().values().stream().filter(s -> s.role() == RaftNode.Role.LEADER).count();
            Check.equal(1L, leaders, "leaders");
            for (RaftNode.Status s : c.statuses().values())
                Check.equal(leader.id(), s.leaderId(), "every node agrees on the leader");
            c.assertSafe();
        }
    }

    @Test
    public void replicatesWritesToEveryNode() {
        try (Cluster c = new Cluster(5, 2)) {
            c.awaitLeader(2000);
            for (int i = 0; i < 100; i++) c.put("k" + i, "v" + i, 1, i + 1, 2000);
            c.awaitConvergence(3000);
            for (String id : c.ids) Check.equal("v99", value(c, id, "k99"), "replica " + id);
            c.assertSafe();
        }
    }

    @Test
    public void leaderCrashFailsOverWithoutLosingCommittedWrites() {
        try (Cluster c = new Cluster(5, 3)) {
            RaftNode first = c.awaitLeader(2000);
            for (int i = 0; i < 20; i++) c.put("before" + i, "x", 1, i + 1, 2000);
            c.crash(first.id());
            RaftNode second = c.awaitLeader(2000);
            Check.isTrue(!second.id().equals(first.id()), "a different node took over");
            Check.isTrue(second.status().term() > 0, "new term");
            for (int i = 0; i < 20; i++) c.put("after" + i, "y", 1, 100 + i, 2000);
            c.restart(first.id()); // the old leader rejoins as a follower and catches up
            c.awaitConvergence(3000);
            for (String id : c.ids) {
                Check.equal("x", value(c, id, "before19"), "pre-crash write on " + id);
                Check.equal("y", value(c, id, "after19"), "post-crash write on " + id);
            }
            c.assertSafe();
        }
    }

    @Test
    public void minorityPartitionCannotCommitAndRejoinsCleanly() throws Exception {
        try (Cluster c = new Cluster(5, 4)) {
            RaftNode old = c.awaitLeader(2000);
            c.put("stable", "1", 1, 1, 2000);
            String buddy = c.ids.stream().filter(id -> !id.equals(old.id())).findFirst().orElseThrow();
            Set<String> minority = Set.of(old.id(), buddy);
            Set<String> majority = Set.copyOf(c.ids.stream().filter(id -> !minority.contains(id)).toList());
            c.partition(minority, majority);

            // The old leader still believes it leads, but cannot reach a quorum.
            CompletableFuture<byte[]> doomed = old.propose(KvStateMachine.put(9, 1, "lost", "never".getBytes()));
            Check.sleep(500);
            Check.isTrue(!doomed.isDone() || doomed.isCompletedExceptionally(), "minority write must not commit");

            // The majority side elects a new leader and keeps serving writes.
            Check.eventually(() -> {
                RaftNode l = c.leader();
                return l != null && majority.contains(l.id());
            }, 3000, "majority elects a leader");
            c.put("progress", "2", 1, 2, 3000);

            c.net.heal();
            c.awaitConvergence(5000);
            Check.isTrue(doomed.isCompletedExceptionally(), "deposed leader failed the pending write");
            for (String id : c.ids) {
                Check.equal(null, value(c, id, "lost"), "uncommitted minority write discarded on " + id);
                Check.equal("2", value(c, id, "progress"), "majority write present on " + id);
            }
            c.assertSafe();
        }
    }

    /**
     * A leader that learns of a newer term fails the writes and reads it was still holding at once, so a client is
     * sent on to the new leader instead of waiting out its timeout. The write would also fail once the node applied
     * another entry at its index, but a node that stays cut off never does, and a read is only ever answered by a
     * leader: with the step down not failing them, both hung on this node for as long as it stayed apart.
     */
    @Test
    public void aDeposedLeaderFailsItsPendingWritesAndReadsAtOnce() throws Exception {
        try (Cluster c = new Cluster(3, 17)) {
            RaftNode old = c.awaitLeader(2000);
            c.put("k", "v", 1, 1, 2000);
            List<String> others = c.ids.stream().filter(id -> !id.equals(old.id())).toList();
            for (String id : others) c.crash(id); // alone, it keeps believing it leads but can commit nothing
            CompletableFuture<byte[]> write = old.propose(KvStateMachine.put(9, 1, "lost", "never".getBytes()));
            CompletableFuture<Void> read = old.readBarrier();
            Check.sleep(100);
            Check.isTrue(!write.isDone() && !read.isDone(), "nothing can be confirmed without a quorum");

            // A heartbeat from a newer term, as a new leader elected on the other side would send.
            long term = old.status().term();
            Transport late = c.net.factory().connect("late", m -> {});
            late.send(old.id(), new Message.AppendEntries(term + 1, others.get(0), 0, 0, List.of(), 0, 1));
            late.close();
            Check.eventually(() -> old.status().role() == RaftNode.Role.FOLLOWER, 1000, "the old leader stepped down");
            Check.eventually(() -> write.isDone() && read.isDone(), 1000, "pending write and read answered");
            for (CompletableFuture<?> f : List.of(write, read)) {
                try {
                    f.get();
                    throw new AssertionError("a deposed leader confirmed a request it never committed");
                } catch (java.util.concurrent.ExecutionException e) {
                    Check.isTrue(e.getCause() instanceof NotLeaderException, "failed as not leader: " + e.getCause());
                }
            }
        }
    }

    @Test
    public void deposedLeaderCannotServeStaleReads() throws Exception {
        try (Cluster c = new Cluster(5, 5)) {
            RaftNode old = c.awaitLeader(2000);
            c.put("k", "old", 1, 1, 2000);
            c.net.partition(Set.of(old.id()), Set.copyOf(c.ids.stream().filter(i -> !i.equals(old.id())).toList()));
            c.put("k", "new", 1, 2, 3000); // committed by the new leader on the majority side

            // The isolated node still has "old" locally and may still think it is leader. ReadIndex must
            // refuse to confirm, so a client never sees the stale value.
            CompletableFuture<Void> read = old.readBarrier();
            try {
                read.get(500, TimeUnit.MILLISECONDS);
                throw new AssertionError("stale leader confirmed a read");
            } catch (java.util.concurrent.TimeoutException | java.util.concurrent.ExecutionException expected) {
                // ok: either still waiting for a quorum, or rejected because it knows it is not leader
            }
            RaftNode current = c.leader();
            current.readBarrier().get(1, TimeUnit.SECONDS);
            Check.equal("new", value(c, current.id(), "k"), "leader read sees the latest write");
            c.net.heal();
            c.assertSafe();
        }
    }

    @Test
    public void aRefusedMessageFromAnOlderTermDoesNotConfirmAReadRound() throws Exception {
        try (Cluster c = new Cluster(5, 14)) {
            RaftNode old = c.awaitLeader(2000);
            c.put("k", "old", 1, 1, 2000);
            List<String> others = c.ids.stream().filter(i -> !i.equals(old.id())).toList();
            String buddy = others.get(0), far = others.get(1);
            // Messages this leader sent before it restarted, from an older term and with a round number its new
            // incarnation has not reached yet, arrive late. The follower refuses them, and its replies go back to
            // the leader carrying the follower's term, which is the leader's current term.
            long term = old.status().term();
            Transport late = c.net.factory().connect("late", m -> {});
            late.send(far, new Message.AppendEntries(term - 1, old.id(), 0, 0, List.of(), 0, Long.MAX_VALUE / 2));
            late.send(far, new Message.InstallSnapshot(term - 1, old.id(), 0, 0, new byte[0], Long.MAX_VALUE / 2));
            late.close();
            Check.sleep(50);
            Set<String> minority = Set.of(old.id(), buddy);
            c.partition(minority, Set.copyOf(c.ids.stream().filter(i -> !minority.contains(i)).toList()));
            c.put("k", "new", 1, 2, 3000); // committed by the new leader on the majority side

            // A refusal acknowledges none of the leader's rounds. Counted as an acknowledgement, it would make a
            // quorum with the leader and its one reachable follower for every read round to come, and the
            // isolated leader would serve the stale value.
            try {
                old.readBarrier().get(500, TimeUnit.MILLISECONDS);
                throw new AssertionError("an isolated leader confirmed a read of " + value(c, old.id(), "k"));
            } catch (java.util.concurrent.TimeoutException | java.util.concurrent.ExecutionException expected) {
                // ok: still waiting for a quorum, or already knows it is not leader
            }
            c.net.heal();
            c.assertSafe();
        }
    }

    /**
     * Replies a follower sent to this leader's previous incarnation, in an older term, arrive after it restarted and
     * was elected again. Its round numbers start over from 0 after a restart, so the high round they carry must not
     * count towards a read round of the new term, or two followers it cannot reach would confirm its reads.
     */
    @Test
    public void aReplyFromAnOlderTermDoesNotConfirmAReadRound() throws Exception {
        try (Cluster c = new Cluster(5, 16)) {
            RaftNode old = c.awaitLeader(2000);
            c.put("k", "old", 1, 1, 2000);
            List<String> others = c.ids.stream().filter(i -> !i.equals(old.id())).toList();
            String buddy = others.get(0), far1 = others.get(1), far2 = others.get(2);
            long term = old.status().term();
            long lateRound = Long.MAX_VALUE / 2;
            Transport late = c.net.factory().connect("late", m -> {});
            late.send(old.id(), new Message.AppendReply(term - 1, far1, true, 0, 0, 0, lateRound));
            late.send(old.id(), new Message.SnapshotReply(term - 1, far2, 0, lateRound));
            late.close();
            Check.sleep(50);
            Check.equal(old.id(), c.leader().id(), "leader after the late replies");
            Set<String> minority = Set.of(old.id(), buddy);
            c.partition(minority, Set.copyOf(c.ids.stream().filter(i -> !minority.contains(i)).toList()));
            c.put("k", "new", 1, 2, 3000); // committed by the new leader on the majority side

            try {
                old.readBarrier().get(500, TimeUnit.MILLISECONDS);
                throw new AssertionError("an isolated leader confirmed a read of " + value(c, old.id(), "k"));
            } catch (java.util.concurrent.TimeoutException | java.util.concurrent.ExecutionException expected) {
                // ok: still waiting for a quorum, or already knows it is not leader
            }
            c.net.heal();
            c.assertSafe();
        }
    }

    /**
     * A leader cut off from the majority can never confirm a read, and without hearing a newer term it stays leader.
     * Reads the caller gave up on (KvServer cancels one when it answers 503 after 3 s) used to stay queued there until
     * the partition healed, so clients retrying through a long partition grew the queue without end.
     */
    @Test
    public void readsTheCallerGaveUpOnDoNotPileUpOnAnIsolatedLeader() throws Exception {
        try (Cluster c = new Cluster(5, 15)) {
            RaftNode old = c.awaitLeader(2000);
            c.put("k", "v", 1, 1, 2000);
            c.partition(Set.of(old.id()), Set.copyOf(c.ids.stream().filter(i -> !i.equals(old.id())).toList()));
            for (int i = 0; i < 500; i++) old.readBarrier().cancel(false);
            CompletableFuture<Void> last = old.readBarrier();
            // The node runs tasks in order, so once a write proposed after the reads is in its log, every read is in.
            long logged = old.status().lastLogIndex();
            old.propose(KvStateMachine.put(9, 1, "never", "committed".getBytes()));
            Check.eventually(() -> old.status().lastLogIndex() > logged, 1000, "write after the reads appended");
            Check.equal(1, old.status().pendingReads(), "reads queued on the isolated leader, only the live one");
            Check.isTrue(!last.isDone() || last.isCompletedExceptionally(), "an isolated leader confirmed a read");
            c.net.heal();
            c.awaitConvergence(5000);
            Check.isTrue(last.isDone(), "the read still waiting was answered once the partition healed");
            c.assertSafe();
        }
    }

    @Test
    public void followerCatchesUpAfterLongOutage() {
        try (Cluster c = new Cluster(5, 6)) {
            RaftNode leader = c.awaitLeader(2000);
            String down = c.ids.stream().filter(id -> !id.equals(leader.id())).findFirst().orElseThrow();
            c.crash(down);
            for (int i = 0; i < 1500; i++) c.put("k" + i, "v" + i, 1, i + 1, 2000); // spans several batches
            c.restart(down);
            c.awaitConvergence(5000);
            Check.equal("v1499", value(c, down, "k1499"), "lagging node caught up");
            c.assertSafe();
        }
    }

    @Test
    public void appendBatchesStayWithinTheByteBudget() {
        RaftConfig f = RaftConfig.fast();
        int budget = 32 * 1024;
        RaftConfig config = new RaftConfig(f.electionMinMs(), f.electionMaxMs(), f.heartbeatMs(), f.maxBatch(),
                100_000, budget);
        try (Cluster c = new Cluster(3, 12, config)) {
            RaftNode leader = c.awaitLeader(2000);
            String down = c.ids.stream().filter(id -> !id.equals(leader.id())).findFirst().orElseThrow();
            c.crash(down);
            String big = "x".repeat(4096);
            for (int i = 0; i < 200; i++) c.put("k" + i, big + i, 1, i + 1, 2000); // 800 KiB behind
            c.restart(down);
            c.awaitConvergence(5000);
            Check.equal(big + 199, value(c, down, "k199"), "lagging node caught up");
            // one entry over the budget may push a batch past it, but never by a whole entry more
            Check.isTrue(c.net.largestFrame() < budget + 2 * 4096, "largest frame " + c.net.largestFrame());
            c.assertSafe();
        }
    }

    @Test
    public void writesFailFastWhenTheNodeStopsOnAStorageFailure() throws Exception {
        raftkv.storage.MemoryStorage real = new raftkv.storage.MemoryStorage();
        java.util.concurrent.atomic.AtomicBoolean broken = new java.util.concurrent.atomic.AtomicBoolean();
        raftkv.storage.Storage storage = (raftkv.storage.Storage) java.lang.reflect.Proxy.newProxyInstance(
                getClass().getClassLoader(), new Class<?>[] {raftkv.storage.Storage.class}, (proxy, method, args) -> {
                    if (broken.get() && method.getName().equals("append"))
                        throw new java.io.UncheckedIOException(new java.io.IOException("disk gone"));
                    try {
                        return method.invoke(real, args);
                    } catch (java.lang.reflect.InvocationTargetException e) {
                        throw e.getCause();
                    }
                });
        try (raftkv.transport.InMemoryNetwork net = new raftkv.transport.InMemoryNetwork(13)) {
            RaftNode node = new RaftNode("n1", List.of(), storage, new KvStateMachine(), RaftConfig.fast(),
                    raftkv.core.Listener.NONE, net.factory());
            node.start();
            try {
                long deadline = System.currentTimeMillis() + 2000;
                while (node.status().role() != RaftNode.Role.LEADER && System.currentTimeMillis() < deadline)
                    Check.sleep(5);
                node.propose(KvStateMachine.put(1, 1, "a", "1".getBytes())).get(2, TimeUnit.SECONDS);
                broken.set(true);
                // The first write hits the failure; the rest are queued behind it when the node stops itself.
                List<CompletableFuture<byte[]>> writes = new java.util.ArrayList<>();
                for (int i = 0; i < 50; i++)
                    writes.add(node.propose(KvStateMachine.put(1, 2 + i, "a", "x".getBytes())));
                for (CompletableFuture<byte[]> w : writes) {
                    try {
                        w.get(1, TimeUnit.SECONDS);
                        throw new AssertionError("a write succeeded on a node that cannot persist");
                    } catch (java.util.concurrent.ExecutionException e) {
                        Check.isTrue(e.getCause() instanceof NotLeaderException, "failed with " + e.getCause());
                    }
                }
                Check.isTrue(!node.isRunning(), "the node stopped itself");
            } finally {
                node.stop();
            }
        }
    }

    /**
     * Stopping a node's loop drops what it has queued but must not interrupt the task it is running: an interrupt
     * during a FileChannel write or force closes the channel. A KvServer closed under write load lost its open Raft log
     * in the middle of an fsync that way, logged a storage failure, and threw from close() before it closed the LSM
     * tables and released the data directory lock, so the directory could not be opened again in that process.
     */
    @Test
    public void stoppingALoopLetsTheRunningTaskFinishItsIoAndDropsTheRest() throws Exception {
        java.nio.file.Path file = java.nio.file.Files.createTempFile("loop", ".dat");
        raftkv.core.ThreadEventLoop loop = new raftkv.core.ThreadEventLoop("loop-test");
        java.util.concurrent.CountDownLatch running = new java.util.concurrent.CountDownLatch(1);
        java.util.concurrent.atomic.AtomicBoolean stopping = new java.util.concurrent.atomic.AtomicBoolean();
        java.util.concurrent.atomic.AtomicBoolean droppedTaskRan = new java.util.concurrent.atomic.AtomicBoolean();
        java.util.concurrent.atomic.AtomicReference<Object> outcome = new java.util.concurrent.atomic.AtomicReference<>();
        try (java.nio.channels.FileChannel ch = java.nio.channels.FileChannel.open(file,
                java.nio.file.StandardOpenOption.WRITE)) {
            loop.execute(() -> {
                running.countDown();
                long deadline = System.currentTimeMillis() + 5000;
                while (!stopping.get() && System.currentTimeMillis() < deadline) Thread.onSpinWait();
                long settle = System.currentTimeMillis() + 200; // long enough for an interrupt from shutdown to land
                while (System.currentTimeMillis() < settle && !Thread.currentThread().isInterrupted()) Thread.onSpinWait();
                try {
                    ch.write(java.nio.ByteBuffer.wrap(new byte[] {1}), 0);
                    ch.force(false);
                    outcome.set("written");
                } catch (java.io.IOException e) {
                    outcome.set(e);
                }
            });
            loop.execute(() -> droppedTaskRan.set(true));
            loop.schedule(() -> droppedTaskRan.set(true), 20);
            running.await();
            stopping.set(true);
            loop.shutdown(); // waits for the running task
            Check.equal("written", outcome.get(), "the running task's write and fsync");
            Check.isTrue(ch.isOpen(), "the file is still open after the loop stopped");
            Check.sleep(100);
            Check.isTrue(!droppedTaskRan.get(), "a queued task or timer ran after shutdown");
            Check.isTrue(!loop.execute(() -> droppedTaskRan.set(true)), "a stopped loop takes no new task");
        }
    }

    /** An event loop the test turns by hand: tasks wait until {@link #drain}, timers until {@link #fireTimers}. */
    private static final class ManualLoop implements raftkv.core.EventLoop {
        final java.util.ArrayDeque<Runnable> tasks = new java.util.ArrayDeque<>();
        final List<Runnable> timers = new java.util.ArrayList<>();

        @Override public long nowMillis() { return 0; }

        @Override
        public boolean execute(Runnable task) {
            tasks.add(task);
            return true;
        }

        @Override
        public Cancellable schedule(Runnable task, long delayMs) {
            timers.add(task);
            return () -> timers.remove(task);
        }

        @Override
        public Cancellable scheduleAtFixedRate(Runnable task, long initialDelayMs, long periodMs) {
            return schedule(task, initialDelayMs);
        }

        @Override public void shutdown() { tasks.clear(); timers.clear(); }

        @Override public boolean inLoop() { return true; }

        void drain() {
            for (Runnable t; (t = tasks.poll()) != null; ) t.run();
        }

        /** Fires every timer pending now; ones they schedule wait for the next call. */
        void fireTimers() {
            List<Runnable> due = new java.util.ArrayList<>(timers);
            timers.clear();
            due.forEach(Runnable::run);
            drain();
        }
    }

    /** A loop with a virtual clock: timers fire when {@link #advanceTo} reaches their due time, in due order. */
    private static final class TimedLoop implements raftkv.core.EventLoop {
        private record Timer(long due, long order, Runnable task) {}

        final java.util.ArrayDeque<Runnable> tasks = new java.util.ArrayDeque<>();
        final java.util.PriorityQueue<Timer> timers = new java.util.PriorityQueue<>(
                java.util.Comparator.comparingLong(Timer::due).thenComparingLong(Timer::order));
        long now, scheduled;

        @Override public long nowMillis() { return now; }

        @Override
        public boolean execute(Runnable task) {
            tasks.add(task);
            return true;
        }

        @Override
        public Cancellable schedule(Runnable task, long delayMs) {
            Timer t = new Timer(now + delayMs, scheduled++, task);
            timers.add(t);
            return () -> timers.remove(t);
        }

        @Override
        public Cancellable scheduleAtFixedRate(Runnable task, long initialDelayMs, long periodMs) {
            return schedule(task, initialDelayMs);
        }

        @Override public void shutdown() { tasks.clear(); timers.clear(); }

        @Override public boolean inLoop() { return true; }

        void drain() {
            for (Runnable t; (t = tasks.poll()) != null; ) t.run();
        }

        long nextDue() {
            return timers.isEmpty() ? Long.MAX_VALUE : timers.peek().due();
        }

        void advanceTo(long time) {
            drain();
            while (!timers.isEmpty() && timers.peek().due() <= time) {
                Timer t = timers.poll();
                now = t.due();
                t.task().run();
                drain();
            }
            now = time;
        }
    }

    /**
     * A vote granted restarts the voter's election timer (Figure 2: a follower times out only if it neither hears
     * from a leader nor grants a vote). The candidate it voted for needs a round trip to win and to send its first
     * heartbeat; a voter whose old timer fires meanwhile starts a PreVote of its own, and once the new leader's
     * heartbeat is late by a little it runs an election against the node it has just elected. Nothing covered the
     * restart: with it removed every test and the simulator seeds in make test still passed, while here n1 probed for
     * an election of its own at the moment its old timer was due, one millisecond after voting for n2. The vote is asked
     * in n1's own term, as when n1 heard of the term before the request arrived; a higher term would make n1 step down,
     * and stepping down restarts the timer on its own.
     */
    @Test
    public void grantingAVoteRestartsTheElectionTimer() {
        TimedLoop loop = new TimedLoop();
        List<Message> sent = new java.util.ArrayList<>();
        raftkv.storage.MemoryStorage storage = new raftkv.storage.MemoryStorage();
        storage.setTermAndVote(2, null); // the candidate's term: no step down, which restarts the timer by itself
        RaftNode n1 = new RaftNode("n1", List.of("n2", "n3"), storage, new KvStateMachine(), RaftConfig.fast(),
                raftkv.core.Listener.NONE, (id, inbound) -> new Transport() {
                    @Override public void send(String to, Message m) { sent.add(m); }

                    @Override public void close() {}
                }, loop, new java.util.Random(1));
        n1.start();
        loop.drain();
        long due = loop.nextDue(); // n1's election timer, the only timer a follower has
        loop.advanceTo(due - 1);
        Check.isTrue(sent.isEmpty(), "n1 sent something before its election timeout");

        n1.receive(new Message.RequestVote(2, "n2", 0, 0, false, 0));
        loop.drain();
        Check.isTrue(sent.size() == 1 && sent.get(0) instanceof Message.VoteReply vr && vr.granted(), "n1 votes for n2");
        Check.equal("n2", storage.votedFor(), "n1's vote is recorded");

        loop.advanceTo(due);
        Check.isTrue(sent.stream().noneMatch(m -> m instanceof Message.RequestVote),
                "n1 probed for an election of its own right after voting for n2");
        loop.advanceTo(due - 1 + RaftConfig.fast().electionMaxMs());
        Check.isTrue(sent.stream().anyMatch(m -> m instanceof Message.RequestVote rv && rv.preVote()),
                "with no leader heard from, n1 times out in the end");
        n1.stop();
    }

    /**
     * A node that has sent PreVote probes and then votes for another candidate in a higher term must drop its own
     * PreVote. It used to keep counting grants for the probe it had sent before stepping down, so one late grant
     * made it start an election in the next term right after voting, and that election deposed the candidate it
     * had just voted for: the disruption PreVote is there to prevent.
     */
    @Test
    public void aLatePreVoteGrantDoesNotStartAnElectionAfterVotingForAnother() {
        ManualLoop loop = new ManualLoop();
        List<Message> sent = new java.util.ArrayList<>();
        raftkv.storage.MemoryStorage storage = new raftkv.storage.MemoryStorage();
        RaftNode n1 = new RaftNode("n1", List.of("n2", "n3"), storage, new KvStateMachine(), RaftConfig.fast(),
                raftkv.core.Listener.NONE, (id, inbound) -> new Transport() {
                    @Override public void send(String to, Message m) { sent.add(m); }

                    @Override public void close() {}
                }, loop, new java.util.Random(1));
        n1.start();
        loop.drain();
        loop.fireTimers(); // the election timeout: n1 sends PreVote probes for term 1
        Check.isTrue(sent.stream().anyMatch(m -> m instanceof Message.RequestVote rv && rv.preVote()), "probes sent");

        n1.receive(new Message.RequestVote(1, "n2", 0, 0, false)); // n2 is already a candidate in term 1
        loop.drain();
        Check.equal("n2", storage.votedFor(), "n1 voted for n2");
        n1.receive(new Message.VoteReply(0, "n3", true, true)); // n3's grant of n1's old probe arrives late
        loop.drain();

        Check.equal(1L, storage.term(), "n1 stayed in the term of the candidate it voted for");
        Check.equal("n2", storage.votedFor(), "vote kept");
        Check.isTrue(sent.stream().noneMatch(m -> m instanceof Message.RequestVote rv && !rv.preVote()),
                "n1 asked for votes of its own");
        n1.stop();
    }

    /**
     * A PreVote grant counts only in the round whose probe it answers. Grants were matched by sender alone, so a
     * grant of an earlier round that arrived after a new round began was counted in it: here n3 granted n1's first
     * probe before n2 became leader, and that late grant made n1 start an election against n2, whom n3 would by
     * then have refused to replace.
     */
    @Test
    public void aGrantFromAnEarlierPreVoteRoundIsNotCounted() {
        ManualLoop loop = new ManualLoop();
        List<Message> sent = new java.util.ArrayList<>();
        raftkv.storage.MemoryStorage storage = new raftkv.storage.MemoryStorage();
        RaftNode n1 = new RaftNode("n1", List.of("n2", "n3"), storage, new KvStateMachine(), RaftConfig.fast(),
                raftkv.core.Listener.NONE, (id, inbound) -> new Transport() {
                    @Override public void send(String to, Message m) { sent.add(m); }

                    @Override public void close() {}
                }, loop, new java.util.Random(1));
        n1.start();
        loop.drain();
        loop.fireTimers(); // first PreVote round
        long first = sent.stream().filter(m -> m instanceof Message.RequestVote rv && rv.preVote())
                .mapToLong(m -> ((Message.RequestVote) m).round()).max().orElseThrow();

        n1.receive(new Message.AppendEntries(1, "n2", 0, 0, List.of(), 0, 1)); // n2 is elected leader of term 1
        loop.drain();
        sent.clear();
        loop.fireTimers(); // n2 goes quiet towards n1: a second PreVote round
        long second = sent.stream().filter(m -> m instanceof Message.RequestVote rv && rv.preVote())
                .mapToLong(m -> ((Message.RequestVote) m).round()).max().orElseThrow();
        Check.isTrue(second != first, "each PreVote round has its own number");

        n1.receive(new Message.VoteReply(1, "n3", true, true, first)); // n3's grant of the first probe, late
        loop.drain();
        Check.equal(1L, storage.term(), "no election from a stale grant");
        Check.isTrue(sent.stream().noneMatch(m -> m instanceof Message.RequestVote rv && !rv.preVote()),
                "n1 asked for votes on a stale grant");

        n1.receive(new Message.VoteReply(1, "n3", true, true, second)); // a grant of the current round still counts
        loop.drain();
        Check.equal(2L, storage.term(), "a current grant starts the election");
        n1.stop();
    }

    /**
     * A leader refuses every PreVote: it is the live leader the probe asks about. A follower that stops getting the
     * leader's heartbeats (a one way link failure, a long pause) while its log is still up to date probes the others;
     * in three nodes the leader's grant plus its own make a majority, and the term 2 election that follows deposes a
     * healthy leader, the disruption PreVote exists to prevent. Only the role check in the leaderAlive test refuses
     * it, since a leader never hears from a leader; removed, every test and the simulator seeds in make test still
     * passed. Here n1 grants n3's up to date probe while a candidate, and refuses the same probe once it leads.
     */
    @Test
    public void aLeaderRefusesAPreVoteFromAnUpToDateFollower() {
        ManualLoop loop = new ManualLoop();
        List<Message> sent = new java.util.ArrayList<>();
        raftkv.storage.MemoryStorage storage = new raftkv.storage.MemoryStorage();
        RaftNode n1 = new RaftNode("n1", List.of("n2", "n3"), storage, new KvStateMachine(), RaftConfig.fast(),
                raftkv.core.Listener.NONE, (id, inbound) -> new Transport() {
                    @Override public void send(String to, Message m) { sent.add(m); }

                    @Override public void close() {}
                }, loop, new java.util.Random(1));
        n1.start();
        loop.drain();
        loop.fireTimers(); // PreVote round
        long round = sent.stream().filter(m -> m instanceof Message.RequestVote rv && rv.preVote())
                .mapToLong(m -> ((Message.RequestVote) m).round()).max().orElseThrow();
        n1.receive(new Message.VoteReply(0, "n2", true, true, round));
        loop.drain();
        Check.equal(RaftNode.Role.CANDIDATE, n1.status().role(), "n1 stands for election in term 1");

        sent.clear();
        n1.receive(new Message.RequestVote(2, "n3", storage.lastIndex(), storage.lastTerm(), true, 7));
        loop.drain();
        Check.isTrue(sent.stream().anyMatch(m -> m instanceof Message.VoteReply vr && vr.preVote() && vr.granted()),
                "a candidate that knows no leader grants the probe");

        n1.receive(new Message.VoteReply(1, "n2", true, false));
        loop.drain();
        Check.equal(RaftNode.Role.LEADER, n1.status().role(), "n1 leads term 1");
        sent.clear();
        n1.receive(new Message.RequestVote(2, "n3", storage.lastIndex(), storage.lastTerm(), true, 8));
        loop.drain();
        Check.isTrue(sent.stream().anyMatch(m -> m instanceof Message.VoteReply vr && vr.preVote() && !vr.granted()),
                "the leader answered the probe with a refusal");
        Check.isTrue(sent.stream().noneMatch(m -> m instanceof Message.VoteReply vr && vr.granted()),
                "the leader granted a PreVote against itself");
        Check.equal(RaftNode.Role.LEADER, n1.status().role(), "n1 still leads");
        Check.equal(1L, storage.term(), "term unchanged");
        n1.stop();
    }

    /**
     * A vote counts only in the term it was granted in. Here n2's grant of n1's term 1 candidacy arrives after that
     * election timed out and n1 is a candidate in term 2, which n2 may since have voted for someone else in. Counted,
     * it would make n1 leader of term 2 next to that other candidate: two leaders in one term, the first thing Raft
     * rules out. Nothing covered the term check on a vote reply: removed, every test and 500 simulator seeds still
     * passed.
     */
    @Test
    public void aVoteGrantedInAnEarlierTermIsNotCounted() {
        ManualLoop loop = new ManualLoop();
        List<Message> sent = new java.util.ArrayList<>();
        raftkv.storage.MemoryStorage storage = new raftkv.storage.MemoryStorage();
        RaftNode n1 = new RaftNode("n1", List.of("n2", "n3"), storage, new KvStateMachine(), RaftConfig.fast(),
                raftkv.core.Listener.NONE, (id, inbound) -> new Transport() {
                    @Override public void send(String to, Message m) { sent.add(m); }

                    @Override public void close() {}
                }, loop, new java.util.Random(1));
        n1.start();
        loop.drain();
        for (long term = 1; term <= 2; term++) { // two elections in a row, each after a granted PreVote
            sent.clear();
            loop.fireTimers();
            long round = sent.stream().filter(m -> m instanceof Message.RequestVote rv && rv.preVote())
                    .mapToLong(m -> ((Message.RequestVote) m).round()).max().orElseThrow();
            n1.receive(new Message.VoteReply(term - 1, "n3", true, true, round));
            loop.drain();
            Check.equal(term, storage.term(), "n1 stands for election");
            Check.equal(RaftNode.Role.CANDIDATE, n1.status().role(), "n1 is a candidate");
        }

        n1.receive(new Message.VoteReply(1, "n2", true, false)); // n2's grant of the term 1 election, late
        loop.drain();
        Check.equal(RaftNode.Role.CANDIDATE, n1.status().role(), "a term 1 vote made n1 leader of term 2");

        n1.receive(new Message.VoteReply(2, "n2", true, false)); // a grant in the current term still counts
        loop.drain();
        Check.equal(RaftNode.Role.LEADER, n1.status().role(), "a term 2 vote makes n1 leader");
        n1.stop();
    }

    /**
     * A rejected AppendEntries skips back a whole term at a time (section 5.3, the optimisation after Figure 7), not one
     * entry per round trip. The follower names the first index of the term that conflicts, and the leader resumes after
     * its own last entry of that term, or at that first index if it has none of the term. Nothing covered either side:
     * with the follower naming the conflicting index itself, or the leader ignoring the term it was told, every test and
     * the simulator seeds in make test still passed, while a follower holding a long run of a deposed leader's entries
     * took one round trip per entry to be repaired.
     */
    @Test
    public void aRejectedAppendBacksUpAWholeTermAtATime() {
        // Follower side: n1 holds index 1 from term 1 and 2..21 from term 2, none of which the term 3 leader has.
        ManualLoop loop = new ManualLoop();
        List<Message> sent = new java.util.ArrayList<>();
        raftkv.storage.MemoryStorage storage = new raftkv.storage.MemoryStorage();
        storage.setTermAndVote(2, null);
        List<raftkv.core.LogEntry> log = new java.util.ArrayList<>();
        log.add(new raftkv.core.LogEntry(1, new byte[0]));
        for (int i = 2; i <= 21; i++) log.add(new raftkv.core.LogEntry(2, KvStateMachine.put(0, 0, "k" + i, new byte[1])));
        storage.append(log);
        storage.sync();
        RaftNode n1 = new RaftNode("n1", List.of("n2", "n3"), storage, new KvStateMachine(), RaftConfig.fast(),
                raftkv.core.Listener.NONE, (id, inbound) -> new Transport() {
                    @Override public void send(String to, Message m) { sent.add(m); }

                    @Override public void close() {}
                }, loop, new java.util.Random(1));
        n1.start();
        loop.drain();
        n1.receive(new Message.AppendEntries(3, "n2", 21, 3, List.of(), 0, 1));
        loop.drain();
        Message.AppendReply reply = sent.stream().filter(m -> m instanceof Message.AppendReply)
                .map(m -> (Message.AppendReply) m).reduce((a, b) -> b).orElseThrow();
        Check.isTrue(!reply.success(), "a mismatch at index 21 is refused");
        Check.equal(2L, reply.conflictTerm(), "the term found at index 21");
        Check.equal(2L, reply.conflictIndex(), "the first index of that term, not index 21");
        n1.stop();

        // Leader side: n1 holds index 1 from term 1 and 2..11 from term 3, and is elected in term 4.
        ManualLoop leaderLoop = new ManualLoop();
        List<Map.Entry<String, Message>> out = new java.util.ArrayList<>();
        raftkv.storage.MemoryStorage leaderStorage = new raftkv.storage.MemoryStorage();
        leaderStorage.setTermAndVote(3, null);
        log.clear();
        log.add(new raftkv.core.LogEntry(1, new byte[0]));
        for (int i = 2; i <= 11; i++) log.add(new raftkv.core.LogEntry(3, KvStateMachine.put(0, 0, "k" + i, new byte[1])));
        leaderStorage.append(log);
        leaderStorage.sync();
        RaftNode leader = new RaftNode("n1", List.of("n2", "n3"), leaderStorage, new KvStateMachine(), RaftConfig.fast(),
                raftkv.core.Listener.NONE, (id, inbound) -> new Transport() {
                    @Override public void send(String to, Message m) { out.add(Map.entry(to, m)); }

                    @Override public void close() {}
                }, leaderLoop, new java.util.Random(1));
        leader.start();
        leaderLoop.drain();
        leaderLoop.fireTimers(); // PreVote round
        long round = out.stream().filter(e -> e.getValue() instanceof Message.RequestVote rv && rv.preVote())
                .mapToLong(e -> ((Message.RequestVote) e.getValue()).round()).max().orElseThrow();
        leader.receive(new Message.VoteReply(3, "n2", true, true, round));
        leaderLoop.drain();
        leader.receive(new Message.VoteReply(4, "n2", true, false));
        leaderLoop.drain();
        Check.equal(RaftNode.Role.LEADER, leader.status().role(), "n1 leads term 4");
        Check.equal(12L, leader.status().lastLogIndex(), "with its no-op at index 12");

        out.clear();
        // n2 has term 2 from index 3 on, a term n1 never saw: resume at index 3, the first of that term.
        leader.receive(new Message.AppendReply(4, "n2", false, 0, 3, 2, 0));
        // n3 has term 3 from index 5 on, which n1 holds up to index 11: resume right after it.
        leader.receive(new Message.AppendReply(4, "n3", false, 0, 5, 3, 0));
        leaderLoop.drain();
        Check.equal(2L, lastAppendTo(out, "n2").prevLogIndex(), "n2 is sent everything after index 2");
        Check.equal(11L, lastAppendTo(out, "n3").prevLogIndex(), "n3 is sent everything after index 11");
        leader.stop();
    }

    /**
     * A candidate that hears from the leader of its own term, by an AppendEntries or an InstallSnapshot, has lost that
     * election and becomes a follower (section 5.2). Nothing covered the step down on an AppendEntries: with it removed,
     * every test and the simulator seeds in make test still passed, while the node followed the leader as a candidate,
     * and /status went on reporting it CANDIDATE next to a leader for as long as that leader lasted. The step down on
     * an InstallSnapshot, the same rule, is checked here too.
     */
    @Test
    public void aCandidateThatHearsFromTheLeaderOfItsTermBecomesAFollower() {
        for (boolean snapshot : new boolean[] {false, true}) {
            ManualLoop loop = new ManualLoop();
            List<Message> sent = new java.util.ArrayList<>();
            raftkv.storage.MemoryStorage storage = new raftkv.storage.MemoryStorage();
            RaftNode n1 = new RaftNode("n1", List.of("n2", "n3"), storage, new KvStateMachine(), RaftConfig.fast(),
                    raftkv.core.Listener.NONE, (id, inbound) -> new Transport() {
                        @Override public void send(String to, Message m) { sent.add(m); }

                        @Override public void close() {}
                    }, loop, new java.util.Random(1));
            n1.start();
            loop.drain();
            loop.fireTimers(); // PreVote round
            long round = sent.stream().filter(m -> m instanceof Message.RequestVote rv && rv.preVote())
                    .mapToLong(m -> ((Message.RequestVote) m).round()).max().orElseThrow();
            n1.receive(new Message.VoteReply(0, "n3", true, true, round));
            loop.drain();
            Check.equal(RaftNode.Role.CANDIDATE, n1.status().role(), "n1 stands for election in term 1");

            KvStateMachine image = new KvStateMachine();
            image.apply(1, 1, KvStateMachine.put(0, 0, "a", "1".getBytes()));
            n1.receive(snapshot ? new Message.InstallSnapshot(1, "n2", 3, 1, image.snapshot(), 1)
                    : new Message.AppendEntries(1, "n2", 0, 0, List.of(), 0, 1));
            loop.drain();
            String how = snapshot ? "an InstallSnapshot" : "an AppendEntries";
            Check.equal(RaftNode.Role.FOLLOWER, n1.status().role(), "after " + how + " from the term 1 leader");
            Check.equal("n2", n1.status().leaderId(), "n1 follows n2 after " + how);
            Check.equal(1L, storage.term(), "the term is unchanged after " + how);
            n1.stop();
        }
    }

    /**
     * A follower whose PreVote is out and which then hears from a live leader drops the PreVote: a grant still on its
     * way, given by a peer that had not heard from the leader yet either, must not start an election. Counted, it bumps
     * the term and deposes the healthy leader, the very disruption PreVote exists to prevent. Nothing covered it: with
     * the PreVote left running on an AppendEntries, every test and the simulator seeds in make test still passed.
     */
    @Test
    public void aPreVoteGrantThatArrivesAfterTheLeaderIsHeardFromStartsNoElection() {
        ManualLoop loop = new ManualLoop();
        List<Message> sent = new java.util.ArrayList<>();
        raftkv.storage.MemoryStorage storage = new raftkv.storage.MemoryStorage();
        storage.setTermAndVote(1, null);
        RaftNode n1 = new RaftNode("n1", List.of("n2", "n3"), storage, new KvStateMachine(), RaftConfig.fast(),
                raftkv.core.Listener.NONE, (id, inbound) -> new Transport() {
                    @Override public void send(String to, Message m) { sent.add(m); }

                    @Override public void close() {}
                }, loop, new java.util.Random(1));
        n1.start();
        loop.drain();
        loop.fireTimers(); // n1 has heard from no leader, so it sends PreVote probes
        long round = sent.stream().filter(m -> m instanceof Message.RequestVote rv && rv.preVote())
                .mapToLong(m -> ((Message.RequestVote) m).round()).max().orElseThrow();
        n1.receive(new Message.AppendEntries(1, "n2", 0, 0, List.of(), 0, 1)); // n2 leads term 1 after all
        loop.drain();
        sent.clear();
        n1.receive(new Message.VoteReply(1, "n3", true, true, round)); // n3's grant of the probe, late
        loop.drain();
        Check.equal(1L, storage.term(), "a late PreVote grant made n1 stand for election");
        Check.equal(RaftNode.Role.FOLLOWER, n1.status().role(), "n1 still follows n2");
        Check.equal("n2", n1.status().leaderId(), "n1 still follows n2");
        Check.isTrue(sent.stream().noneMatch(m -> m instanceof Message.RequestVote),
                "n1 asked for votes against a live leader");
        n1.stop();
    }

    /**
     * A refusal never moves a follower's next index back to or below what that follower has already acknowledged. The
     * network may reorder replies, so a refusal from an earlier probe in this term can arrive after the follower has
     * caught up; everything up to its match index is known to be on it. Nothing covered the floor: with it removed,
     * every test and the simulator seeds in make test still passed, while here such a late refusal made the leader
     * resend n2 its whole snapshot, entries n2 already held.
     */
    @Test
    public void aLateRefusalDoesNotSendAFollowerWhatItAlreadyAcknowledged() {
        ManualLoop loop = new ManualLoop();
        List<Map.Entry<String, Message>> out = new java.util.ArrayList<>();
        raftkv.storage.MemoryStorage storage = new raftkv.storage.MemoryStorage();
        storage.setTermAndVote(3, null);
        KvStateMachine image = new KvStateMachine();
        image.apply(1, 1, KvStateMachine.put(0, 0, "a", "1".getBytes()));
        storage.installSnapshot(5, 1, image.snapshot()); // entries 1 to 5 live only in the snapshot
        List<raftkv.core.LogEntry> log = new java.util.ArrayList<>();
        for (int i = 6; i <= 11; i++) log.add(new raftkv.core.LogEntry(3, KvStateMachine.put(0, 0, "k" + i, new byte[1])));
        storage.append(log);
        storage.sync();
        RaftNode n1 = new RaftNode("n1", List.of("n2", "n3"), storage, new KvStateMachine(), RaftConfig.fast(),
                raftkv.core.Listener.NONE, (id, inbound) -> new Transport() {
                    @Override public void send(String to, Message m) { out.add(Map.entry(to, m)); }

                    @Override public void close() {}
                }, loop, new java.util.Random(1));
        n1.start();
        loop.drain();
        loop.fireTimers(); // PreVote round
        long round = out.stream().filter(e -> e.getValue() instanceof Message.RequestVote rv && rv.preVote())
                .mapToLong(e -> ((Message.RequestVote) e.getValue()).round()).max().orElseThrow();
        n1.receive(new Message.VoteReply(3, "n2", true, true, round));
        loop.drain();
        n1.receive(new Message.VoteReply(4, "n2", true, false));
        loop.drain();
        Check.equal(RaftNode.Role.LEADER, n1.status().role(), "n1 leads term 4");
        Check.equal(12L, n1.status().lastLogIndex(), "with its no-op at index 12");

        n1.receive(new Message.AppendReply(4, "n2", true, 12, 0, 0, 0)); // n2 holds everything
        loop.drain();
        out.clear();
        n1.receive(new Message.AppendReply(4, "n2", false, 0, 1, 0, 0)); // an earlier probe's refusal, late
        loop.drain();
        Check.isTrue(out.stream().noneMatch(e -> e.getKey().equals("n2") && e.getValue() instanceof Message.InstallSnapshot),
                "the late refusal made n1 send n2 a snapshot of entries n2 already holds");
        Check.equal(12L, lastAppendTo(out, "n2").prevLogIndex(), "n2 is sent only what comes after index 12");
        n1.stop();
    }

    /**
     * A snapshot that reaches a follower after the entries past it (the network reorders, and a leader that sent an
     * image can go on to send what follows it) keeps those entries, when the follower's entry at the snapshot's last
     * index has its term (section 7). The follower has already acknowledged them, so its leader may have counted them
     * towards committing; dropping them loses entries a majority was counted as holding, and the leader, which never
     * moves a follower back past what it acknowledged, keeps probing after an entry the follower no longer has.
     * Nothing covered keeping the suffix: with the storage discarding the whole log instead, every test and the
     * simulator seeds in make test still passed, while here n1 went from eight entries to five.
     */
    @Test
    public void aLateSnapshotKeepsTheEntriesAfterItThatAgreeWithIt() {
        ManualLoop loop = new ManualLoop();
        List<Map.Entry<String, Message>> out = new java.util.ArrayList<>();
        raftkv.storage.MemoryStorage storage = new raftkv.storage.MemoryStorage();
        storage.setTermAndVote(2, null);
        KvStateMachine sm = new KvStateMachine();
        RaftNode n1 = new RaftNode("n1", List.of("n2", "n3"), storage, sm, RaftConfig.fast(),
                raftkv.core.Listener.NONE, (id, inbound) -> new Transport() {
                    @Override public void send(String to, Message m) { out.add(Map.entry(to, m)); }

                    @Override public void close() {}
                }, loop, new java.util.Random(1));
        n1.start();
        loop.drain();

        List<raftkv.core.LogEntry> log = new java.util.ArrayList<>();
        KvStateMachine image = new KvStateMachine();
        for (int i = 1; i <= 8; i++) {
            byte[] put = KvStateMachine.put(0, 0, "k" + i, ("v" + i).getBytes());
            log.add(new raftkv.core.LogEntry(2, put));
            if (i <= 5) image.apply(i, 2, put);
        }
        n1.receive(new Message.AppendEntries(2, "n2", 0, 0, log, 3, 7));
        loop.drain();
        Message.AppendReply ack = (Message.AppendReply) out.get(out.size() - 1).getValue();
        Check.isTrue(ack.success() && ack.matchIndex() == 8, "n1 acknowledges all eight entries");

        n1.receive(new Message.InstallSnapshot(2, "n2", 5, 2, image.snapshot(), 6)); // sent before the entries
        loop.drain();
        Check.equal(5L, n1.status().snapshotIndex(), "n1 installs the snapshot");
        Check.equal(8L, n1.status().lastLogIndex(), "the late snapshot dropped entries n1 had acknowledged");

        out.clear();
        n1.receive(new Message.AppendEntries(2, "n2", 8, 2, List.of(), 8, 8)); // the leader carries on after 8
        loop.drain();
        Message.AppendReply reply = (Message.AppendReply) out.get(out.size() - 1).getValue();
        Check.isTrue(reply.success() && reply.matchIndex() == 8, "n1 refused a heartbeat after the entries it acknowledged");
        Check.equal(8L, n1.status().lastApplied(), "n1 applies up to the leader's commit");
        Check.equal("v8", new String(sm.get("k8")), "the entry after the snapshot reaches the state machine");
        n1.stop();
    }

    /**
     * A follower that needs the snapshot is sent it once, not again on every heartbeat or refusal while that one is on
     * its way: an image can be tens of megabytes, and the follower would install each copy from scratch. Nothing covered
     * the throttle: with it removed, every test and the simulator seeds in make test still passed, while here the
     * leader sent n2 the whole image four times before n2 had answered the first.
     */
    @Test
    public void aSnapshotStillOnItsWayIsNotSentAgain() {
        ManualLoop loop = new ManualLoop();
        List<Map.Entry<String, Message>> out = new java.util.ArrayList<>();
        raftkv.storage.MemoryStorage storage = new raftkv.storage.MemoryStorage();
        storage.setTermAndVote(1, null);
        KvStateMachine image = new KvStateMachine();
        image.apply(1, 1, KvStateMachine.put(0, 0, "a", "1".getBytes()));
        storage.installSnapshot(5, 1, image.snapshot()); // entries 1 to 5 live only in the snapshot
        RaftNode n1 = new RaftNode("n1", List.of("n2", "n3"), storage, new KvStateMachine(), RaftConfig.fast(),
                raftkv.core.Listener.NONE, (id, inbound) -> new Transport() {
                    @Override public void send(String to, Message m) { out.add(Map.entry(to, m)); }

                    @Override public void close() {}
                }, loop, new java.util.Random(1));
        n1.start();
        loop.drain();
        loop.fireTimers(); // PreVote round
        long round = out.stream().filter(e -> e.getValue() instanceof Message.RequestVote rv && rv.preVote())
                .mapToLong(e -> ((Message.RequestVote) e.getValue()).round()).max().orElseThrow();
        n1.receive(new Message.VoteReply(1, "n2", true, true, round));
        loop.drain();
        n1.receive(new Message.VoteReply(2, "n2", true, false));
        loop.drain();
        Check.equal(RaftNode.Role.LEADER, n1.status().role(), "n1 leads term 2");

        out.clear();
        n1.receive(new Message.AppendReply(2, "n2", false, 0, 1, 0, 0)); // n2's log is empty
        loop.drain();
        java.util.function.LongSupplier snapshotsToN2 = () -> out.stream()
                .filter(e -> e.getKey().equals("n2") && e.getValue() instanceof Message.InstallSnapshot).count();
        Check.equal(1L, snapshotsToN2.getAsLong(), "n2 is sent the snapshot");

        loop.fireTimers(); // a heartbeat
        for (int i = 0; i < 2; i++) n1.receive(new Message.AppendReply(2, "n2", false, 0, 1, 0, 0)); // late refusals
        loop.drain();
        Check.equal(1L, snapshotsToN2.getAsLong(), "the snapshot is sent again before n2 has answered");

        n1.receive(new Message.SnapshotReply(2, "n2", 5, 0));
        loop.drain();
        Check.equal(5L, lastAppendTo(out, "n2").prevLogIndex(), "after its answer n2 gets the entries past 5");
        Check.equal(1L, snapshotsToN2.getAsLong(), "and no other snapshot");
        n1.stop();
    }

    /**
     * The throttle lasts only while a snapshot is on its way: once the follower has answered, a follower that needs
     * another one gets it at once. It can need one soon after: the entries sent after its snapshot may be lost while
     * the leader, applying quickly, compacts past them. Nothing covered lifting the throttle on the answer: with it
     * kept, every test and the simulator seeds in make test still passed, while here the leader held n2 back for an
     * election timeout after n2 had installed the first image, and under this test's clock, which never moves,
     * for good.
     */
    @Test
    public void anAnsweredSnapshotDoesNotHoldBackTheNextOne() {
        ManualLoop loop = new ManualLoop();
        List<Map.Entry<String, Message>> out = new java.util.ArrayList<>();
        raftkv.storage.MemoryStorage storage = new raftkv.storage.MemoryStorage();
        storage.setTermAndVote(1, null);
        KvStateMachine image = new KvStateMachine();
        image.apply(1, 1, KvStateMachine.put(0, 0, "a", "1".getBytes()));
        storage.installSnapshot(5, 1, image.snapshot()); // entries 1 to 5 live only in the snapshot
        RaftConfig f = RaftConfig.fast();
        RaftConfig compactEveryTwo = new RaftConfig(f.electionMinMs(), f.electionMaxMs(), f.heartbeatMs(), f.maxBatch(), 2);
        RaftNode n1 = new RaftNode("n1", List.of("n2", "n3"), storage, new KvStateMachine(), compactEveryTwo,
                raftkv.core.Listener.NONE, (id, inbound) -> new Transport() {
                    @Override public void send(String to, Message m) { out.add(Map.entry(to, m)); }

                    @Override public void close() {}
                }, loop, new java.util.Random(1));
        n1.start();
        loop.drain();
        loop.fireTimers(); // PreVote round
        long round = out.stream().filter(e -> e.getValue() instanceof Message.RequestVote rv && rv.preVote())
                .mapToLong(e -> ((Message.RequestVote) e.getValue()).round()).max().orElseThrow();
        n1.receive(new Message.VoteReply(1, "n2", true, true, round));
        loop.drain();
        n1.receive(new Message.VoteReply(2, "n2", true, false));
        loop.drain();
        Check.equal(RaftNode.Role.LEADER, n1.status().role(), "n1 leads term 2");
        n1.receive(new Message.AppendReply(2, "n3", true, 6, 0, 0, 0)); // n3 holds the no-op at 6
        loop.drain();
        Check.equal(6L, n1.status().commitIndex(), "the no-op commits with n3");

        java.util.function.LongSupplier snapshotsToN2 = () -> out.stream()
                .filter(e -> e.getKey().equals("n2") && e.getValue() instanceof Message.InstallSnapshot).count();
        out.clear();
        n1.receive(new Message.AppendReply(2, "n2", false, 0, 1, 0, 0)); // n2's log is empty
        loop.drain();
        Check.equal(1L, snapshotsToN2.getAsLong(), "n2 is sent the snapshot");
        n1.receive(new Message.SnapshotReply(2, "n2", 6, 0));
        loop.drain();

        n1.propose(KvStateMachine.put(0, 0, "b", "2".getBytes())); // entries 7 and 8; what n2 is sent of them is lost
        n1.propose(KvStateMachine.put(0, 0, "c", "3".getBytes()));
        loop.drain();
        n1.receive(new Message.AppendReply(2, "n3", true, 8, 0, 0, 0));
        loop.drain();
        Check.equal(8L, n1.status().commitIndex(), "the writes commit with n3");
        Check.equal(8L, n1.status().snapshotIndex(), "n1 compacts past what n2 holds");

        n1.receive(new Message.AppendReply(2, "n2", false, 0, 7, 0, 0)); // n2 still ends at 6
        loop.drain();
        Check.equal(2L, snapshotsToN2.getAsLong(), "n2, which answered the first snapshot, is not sent the second");
        n1.stop();
    }

    /**
     * A batch stops before the entry that would take its commands past maxBatchBytes, but always carries at least one
     * entry, so a command larger than the whole budget is still sent, on its own. appendBatchesStayWithinTheByteBudget
     * covers the cap with 4 KiB values under a 32 KiB budget, where no single command is over it; with the "at least
     * one" removed, every test and the simulator seeds in make test still passed, while here the leader sent n2 an
     * empty AppendEntries for index 5 on every try, so the write never committed and nothing after it could either.
     */
    @Test
    public void aCommandLargerThanTheBatchBudgetIsStillSentOnItsOwn() {
        ManualLoop loop = new ManualLoop();
        List<Map.Entry<String, Message>> out = new java.util.ArrayList<>();
        raftkv.storage.MemoryStorage storage = new raftkv.storage.MemoryStorage();
        storage.setTermAndVote(1, null);
        RaftConfig f = RaftConfig.fast();
        RaftConfig budget100 = new RaftConfig(f.electionMinMs(), f.electionMaxMs(), f.heartbeatMs(), f.maxBatch(),
                100_000, 100);
        RaftNode n1 = new RaftNode("n1", List.of("n2", "n3"), storage, new KvStateMachine(), budget100,
                raftkv.core.Listener.NONE, (id, inbound) -> new Transport() {
                    @Override public void send(String to, Message m) { out.add(Map.entry(to, m)); }

                    @Override public void close() {}
                }, loop, new java.util.Random(1));
        n1.start();
        loop.drain();
        loop.fireTimers(); // PreVote round
        long round = out.stream().filter(e -> e.getValue() instanceof Message.RequestVote rv && rv.preVote())
                .mapToLong(e -> ((Message.RequestVote) e.getValue()).round()).max().orElseThrow();
        n1.receive(new Message.VoteReply(1, "n2", true, true, round));
        loop.drain();
        n1.receive(new Message.VoteReply(2, "n2", true, false));
        loop.drain();
        Check.equal(RaftNode.Role.LEADER, n1.status().role(), "n1 leads term 2");
        n1.receive(new Message.AppendReply(2, "n2", true, 1, 0, 0, 0)); // n2 has the no-op at index 1
        loop.drain();

        out.clear();
        for (int i = 0; i < 3; i++) n1.propose(KvStateMachine.put(0, 0, "k", new byte[18])); // 40 byte commands
        CompletableFuture<byte[]> big = n1.propose(KvStateMachine.put(0, 0, "k", new byte[278])); // 300 bytes
        loop.drain(); // indexes 2 to 5, flushed together
        for (long match = 3; match <= 5; match++) {
            n1.receive(new Message.AppendReply(2, "n2", true, match, 0, 0, 0));
            loop.drain();
        }
        List<Integer> batches = out.stream()
                .filter(e -> e.getKey().equals("n2") && e.getValue() instanceof Message.AppendEntries)
                .map(e -> ((Message.AppendEntries) e.getValue()).entries().size()).toList();
        Check.equal(List.of(2, 1, 1), batches, "entries per batch to n2 (40 + 40, then 40, then 300 alone)");
        Check.isTrue(big.isDone() && !big.isCompletedExceptionally(), "the 300 byte write committed");
        Check.equal(5L, n1.status().commitIndex(), "commit index");
        n1.stop();
    }

    /**
     * A node elected again starts its count of what each follower holds from nothing. What a follower acknowledged in
     * the node's earlier term proves nothing now: the entries it acknowledged may since have been overwritten, on the
     * node itself and on the follower, by another leader. Here n1 led term 2 and n2 acknowledged index 2, which never
     * committed; n3's term 3 replaced it, and in term 4 n1 put its no-op at index 2. Counting n2's old acknowledgement
     * there committed the no-op with only n1 and n3 holding it, two of five. Nothing covered the reset: kept from the
     * earlier term instead, every test and the simulator seeds in make test still passed.
     */
    @Test
    public void aLeaderElectedAgainDoesNotCountAcknowledgementsFromItsEarlierTerm() {
        ManualLoop loop = new ManualLoop();
        List<Map.Entry<String, Message>> out = new java.util.ArrayList<>();
        raftkv.storage.MemoryStorage storage = new raftkv.storage.MemoryStorage();
        storage.setTermAndVote(1, null);
        RaftNode n1 = new RaftNode("n1", List.of("n2", "n3", "n4", "n5"), storage, new KvStateMachine(),
                RaftConfig.fast(), raftkv.core.Listener.NONE, (id, inbound) -> new Transport() {
                    @Override public void send(String to, Message m) { out.add(Map.entry(to, m)); }

                    @Override public void close() {}
                }, loop, new java.util.Random(1));
        n1.start();
        loop.drain();
        electN1(n1, loop, out, 2, "n2", "n3");
        n1.propose(KvStateMachine.put(0, 0, "x", "1".getBytes())); // index 2, after the no-op
        loop.drain();
        n1.receive(new Message.AppendReply(2, "n2", true, 2, 0, 0, 0));
        loop.drain();
        Check.equal(0L, n1.status().commitIndex(), "commit index with only n1 and n2 holding index 2");

        // n3 leads term 3 with its own no-op at index 1, and n1's entries of term 2 are gone.
        n1.receive(new Message.AppendEntries(3, "n3", 0, 0, List.of(new raftkv.core.LogEntry(3, new byte[0])), 0, 1));
        loop.drain();
        Check.equal(1L, n1.status().lastLogIndex(), "n1's log after n3's term 3 replaced it");

        electN1(n1, loop, out, 4, "n3", "n4");
        Check.equal(2L, n1.status().lastLogIndex(), "n1's no-op of term 4 is at index 2");
        n1.receive(new Message.AppendReply(4, "n3", true, 2, 0, 0, 0));
        loop.drain();
        Check.equal(0L, n1.status().commitIndex(), "commit index with only n1 and n3 holding index 2 of term 4");
        n1.receive(new Message.AppendReply(4, "n4", true, 2, 0, 0, 0));
        loop.drain();
        Check.equal(2L, n1.status().commitIndex(), "commit index once n4 holds it too");
        n1.stop();
    }

    /** Fires n1's election timer and grants it the PreVote and then the vote of term {@code term} from a and b. */
    private static void electN1(RaftNode n1, ManualLoop loop, List<Map.Entry<String, Message>> out, long term,
                                String a, String b) {
        out.clear();
        loop.fireTimers(); // PreVote round
        long round = out.stream().filter(e -> e.getValue() instanceof Message.RequestVote rv && rv.preVote())
                .mapToLong(e -> ((Message.RequestVote) e.getValue()).round()).max().orElseThrow();
        for (String peer : List.of(a, b)) n1.receive(new Message.VoteReply(term - 1, peer, true, true, round));
        loop.drain();
        for (String peer : List.of(a, b)) n1.receive(new Message.VoteReply(term, peer, true, false));
        loop.drain();
        Check.equal(RaftNode.Role.LEADER, n1.status().role(), "n1 leads term " + term);
        Check.equal(term, n1.status().term(), "n1's term");
    }

    private static Message.AppendEntries lastAppendTo(List<Map.Entry<String, Message>> out, String peer) {
        return out.stream().filter(e -> e.getKey().equals(peer) && e.getValue() instanceof Message.AppendEntries)
                .map(e -> (Message.AppendEntries) e.getValue()).reduce((a, b) -> b).orElseThrow();
    }

    /**
     * A follower may commit only up to the last entry the AppendEntries proved matches the leader's log (Figure 2,
     * receiver rule 5), never all the way to the leader's commit index when its own log runs further. Here n1 holds
     * x=stale at index 3 from term 1, which no leader ever committed, while leader n2 committed x=new at index 3 in
     * term 2. A batch cut short at index 2 carries a leader commit of 3: committing to 3 then would apply x=stale
     * on n1 and its replica would diverge for good. Nothing covered this: with the commit taken as the leader's,
     * capped only by the log's end, every test and 500 simulator seeds still passed.
     */
    @Test
    public void aFollowerCommitsNoFurtherThanTheEntriesKnownToMatchTheLeader() {
        ManualLoop loop = new ManualLoop();
        KvStateMachine machine = new KvStateMachine();
        raftkv.storage.MemoryStorage storage = new raftkv.storage.MemoryStorage();
        storage.setTermAndVote(1, null);
        storage.append(List.of(new raftkv.core.LogEntry(1, new byte[0]),
                new raftkv.core.LogEntry(1, KvStateMachine.put(0, 0, "a", "1".getBytes())),
                new raftkv.core.LogEntry(1, KvStateMachine.put(0, 0, "x", "stale".getBytes()))));
        storage.sync();
        RaftNode n1 = new RaftNode("n1", List.of("n2", "n3"), storage, machine, RaftConfig.fast(),
                raftkv.core.Listener.NONE, (id, inbound) -> new Transport() {
                    @Override public void send(String to, Message m) {}

                    @Override public void close() {}
                }, loop, new java.util.Random(1));
        n1.start();
        loop.drain();

        // n2, leader of term 2, has a=1 at index 2 too but x=new at index 3, committed. Its batch stops at index 2.
        n1.receive(new Message.AppendEntries(2, "n2", 1, 1,
                List.of(new raftkv.core.LogEntry(1, KvStateMachine.put(0, 0, "a", "1".getBytes()))), 3, 1));
        loop.drain();
        Check.equal(2L, n1.status().commitIndex(), "commit index after a batch that ends at index 2");
        Check.isTrue(machine.get("x") == null, "x=stale, never committed, was applied");

        n1.receive(new Message.AppendEntries(2, "n2", 2, 1,
                List.of(new raftkv.core.LogEntry(2, KvStateMachine.put(0, 0, "x", "new".getBytes()))), 3, 2));
        loop.drain();
        Check.equal(3L, n1.status().commitIndex(), "commit index once index 3 matches the leader");
        Check.equal("new", new String(machine.get("x")), "x as the leader committed it");
        n1.stop();
    }

    /**
     * Pipelined AppendEntries can arrive out of order, so a follower that already holds entries 1 to 3 from the leader
     * can then be handed an older message carrying only entry 1. It must keep 2 and 3: it acknowledged them, and the
     * leader may already have counted them towards a commit. Cutting the log back to the end of every message lost them
     * here, and if the leader then crashed a committed write could be gone. Only an entry whose term really differs
     * from the leader's may truncate the log.
     */
    @Test
    public void aStaleShorterAppendDoesNotTruncateEntriesAlreadyAcknowledged() {
        ManualLoop loop = new ManualLoop();
        KvStateMachine machine = new KvStateMachine();
        raftkv.storage.MemoryStorage storage = new raftkv.storage.MemoryStorage();
        List<Message> sent = new java.util.ArrayList<>();
        RaftNode n1 = new RaftNode("n1", List.of("n2", "n3"), storage, machine, RaftConfig.fast(),
                raftkv.core.Listener.NONE, (id, inbound) -> new Transport() {
                    @Override public void send(String to, Message m) { sent.add(m); }

                    @Override public void close() {}
                }, loop, new java.util.Random(1));
        n1.start();
        loop.drain();

        raftkv.core.LogEntry a = new raftkv.core.LogEntry(2, KvStateMachine.put(0, 0, "a", "1".getBytes()));
        raftkv.core.LogEntry b = new raftkv.core.LogEntry(2, KvStateMachine.put(0, 0, "b", "2".getBytes()));
        raftkv.core.LogEntry c = new raftkv.core.LogEntry(2, KvStateMachine.put(0, 0, "c", "3".getBytes()));
        n1.receive(new Message.AppendEntries(2, "n2", 0, 0, List.of(a, b, c), 0, 2));
        loop.drain();
        Check.equal(3L, n1.status().lastLogIndex(), "entries 1 to 3 appended");

        n1.receive(new Message.AppendEntries(2, "n2", 0, 0, List.of(a), 0, 1)); // the older message, late
        loop.drain();
        Check.equal(3L, n1.status().lastLogIndex(), "entries 2 and 3 kept after a late message that stops at 1");
        Check.equal(2L, storage.termAt(3), "term of entry 3");
        Message.AppendReply last = (Message.AppendReply) sent.get(sent.size() - 1);
        Check.isTrue(last.success(), "the late message is still accepted");

        // A real conflict does truncate: the leader of term 3 has a different entry 2 and no entry 3.
        raftkv.core.LogEntry b3 = new raftkv.core.LogEntry(3, KvStateMachine.put(0, 0, "b", "new".getBytes()));
        n1.receive(new Message.AppendEntries(3, "n3", 1, 2, List.of(b3), 2, 3));
        loop.drain();
        Check.equal(2L, n1.status().lastLogIndex(), "the conflicting suffix is replaced");
        Check.equal(3L, storage.termAt(2), "term of the leader's entry 2");
        Check.equal("new", new String(machine.get("b")), "b as the new leader committed it");
        Check.isTrue(machine.get("c") == null, "c, never committed, was not applied");
        n1.stop();
    }

    private static RaftConfig snapshotEvery(int entries) {
        RaftConfig f = RaftConfig.fast();
        return new RaftConfig(f.electionMinMs(), f.electionMaxMs(), f.heartbeatMs(), f.maxBatch(), entries);
    }

    @Test
    public void laggingFollowerCatchesUpFromASnapshot() {
        try (Cluster c = new Cluster(5, 10, snapshotEvery(50))) {
            RaftNode leader = c.awaitLeader(2000);
            String down = c.ids.stream().filter(id -> !id.equals(leader.id())).findFirst().orElseThrow();
            c.crash(down);
            for (int i = 0; i < 400; i++) c.put("k" + (i % 40), "v" + i, 1, i + 1, 2000);
            Check.isTrue(c.leader().status().snapshotIndex() > 300, "leader compacted its log");
            c.restart(down); // the entries it needs are gone from the leader's log: it must get the snapshot
            c.awaitConvergence(5000);
            Check.isTrue(c.node(down).status().snapshotIndex() > 0, "follower installed a snapshot");
            Check.equal(c.machine(leader.id()).dump(), c.machine(down).dump(), "same state as the leader");
            Check.equal("v399", value(c, down, "k39"), "latest value");
            c.assertSafe();
        }
    }

    /**
     * A follower on the in memory engine that caught up through InstallSnapshot holds the state before the snapshot
     * index only in the image it was sent: its log starts after it. So the image must be kept in its storage along
     * with the index. Were it kept with an empty image, the follower would restart with every key the snapshot covers
     * gone and then apply only the entries after it: a replica that silently disagrees with the rest and can be elected.
     * The follower is cut off before it restarts, so it can only come back from its own disk.
     */
    @Test
    public void aFollowerRestartsFromTheSnapshotItInstalled() {
        try (Cluster c = new Cluster(3, 21, snapshotEvery(50))) {
            RaftNode leader = c.awaitLeader(2000);
            String down = c.ids.stream().filter(id -> !id.equals(leader.id())).findFirst().orElseThrow();
            c.crash(down);
            for (int i = 0; i < 200; i++) c.put("k" + (i % 20), "v" + i, 1, i + 1, 2000);
            c.restart(down);
            c.awaitConvergence(5000);
            long installed = c.node(down).status().snapshotIndex();
            Check.isTrue(installed > 0, "follower installed a snapshot");
            Map<String, String> expected = c.machine(down).dump();

            c.partition(Set.of(down), Set.copyOf(c.ids.stream().filter(id -> !id.equals(down)).toList()));
            c.crash(down);
            c.restart(down);
            Check.eventually(() -> c.node(down).status().lastApplied() == installed, 2000,
                    "restored up to the snapshot at " + installed + ": " + c.node(down).status());
            Check.equal(20, c.machine(down).dump().size(), "every key the snapshot covers is back");
            c.net.heal();
            c.awaitConvergence(5000);
            Check.equal(expected, c.machine(down).dump(), "same state as before the restart");
            c.assertSafe();
        }
    }

    /**
     * The leader resends a snapshot to a follower that has not answered within an election timeout, so a follower that
     * caught up from the first copy can be handed a late one for an index it has long committed. Installing it would
     * roll its state machine and commit index back to that point, and discard log entries it has acknowledged and the
     * leader counted towards a commit.
     */
    @Test
    public void aLateSnapshotForAnIndexAlreadyCommittedIsIgnored() {
        try (Cluster c = new Cluster(3, 16)) {
            RaftNode leader = c.awaitLeader(2000);
            for (int i = 1; i <= 5; i++) c.put("k", "v" + i, 1, i, 2000);
            c.awaitConvergence(2000);
            String f = c.ids.stream().filter(id -> !id.equals(leader.id())).findFirst().orElseThrow();
            Set<String> rest = Set.copyOf(c.ids.stream().filter(id -> !id.equals(f)).toList());
            c.partition(Set.of(f, "late"), rest); // no heartbeat may repair the follower before we look at it
            RaftNode.Status before = c.node(f).status();

            // An image of the state at index 1, the leader's no-op: empty, as it was then.
            Transport late = c.net.factory().connect("late", m -> {});
            late.send(f, new Message.InstallSnapshot(before.term(), leader.id(), 1, before.term(), new byte[0], 0));
            late.close();
            Check.sleep(50);

            RaftNode.Status after = c.node(f).status();
            Check.isTrue(after.commitIndex() >= before.commitIndex(), "commit index went back from "
                    + before.commitIndex() + " to " + after.commitIndex());
            Check.isTrue(after.lastLogIndex() >= before.lastLogIndex(), "acknowledged entries were discarded: log went from "
                    + before.lastLogIndex() + " to " + after.lastLogIndex());
            Check.equal("v5", value(c, f, "k"), "follower still holds the latest committed value");
            c.net.heal();
            c.assertSafe();
        }
    }

    @Test
    public void restartRestoresFromSnapshotAndReplaysTheRest() {
        try (Cluster c = new Cluster(3, 11, snapshotEvery(25))) {
            c.awaitLeader(2000);
            c.put("dup", "first", 2, 1, 2000); // client 2's only write, soon buried in a snapshot
            for (int i = 0; i < 110; i++) c.put("k" + i, "v" + i, 1, i + 1, 2000);
            for (String id : c.ids) c.crash(id);
            for (String id : c.ids) c.restart(id);
            c.awaitLeader(3000);
            c.put("after", "restart", 1, 1000, 2000);
            c.awaitConvergence(3000);
            for (String id : c.ids) {
                Check.equal("v109", value(c, id, "k109"), "entry after the snapshot replayed on " + id);
                Check.equal("v3", value(c, id, "k3"), "entry inside the snapshot restored on " + id);
            }
            // Client 2 retries its write (same sequence number): its session lives only in the snapshot now, and
            // must still stop the retry from being applied a second time.
            c.put("dup", "second", 2, 1, 2000);
            c.awaitConvergence(3000);
            for (String id : c.ids) Check.equal("first", value(c, id, "dup"), "deduplicated across the snapshot");
            c.assertSafe();
        }
    }

    @Test
    public void wholeClusterRestartRecoversFromStorage() {
        try (Cluster c = new Cluster(5, 7)) {
            c.awaitLeader(2000);
            for (int i = 0; i < 50; i++) c.put("k" + i, "v" + i, 1, i + 1, 2000);
            for (String id : c.ids) c.crash(id);
            for (String id : c.ids) c.restart(id);
            c.awaitLeader(3000);
            c.put("after", "restart", 1, 1000, 2000); // a new term commit also commits the recovered log
            c.awaitConvergence(3000);
            for (String id : c.ids) Check.equal("v49", value(c, id, "k49"), "recovered on " + id);
            c.assertSafe();
        }
    }

    /**
     * After a restart, entries the LSM has already flushed must not be applied to it again. Every memtable flush
     * moves the LSM's durable index past the log's snapshot, and recover() moves the snapshot up to it. Nothing
     * covered that step: removed, every other test, the simulator's seeds included, still passed, while the
     * restarted node replayed the log from its older snapshot onto the newer state. A write without a client id
     * is not deduplicated, so a compare and set that failed the first time succeeded on the replay: x ended at
     * "c" on this node, while the log committed "b" and every other replica holds it.
     */
    @Test
    public void aRestartDoesNotApplyAgainWhatTheLsmAlreadyFlushed() throws Exception {
        java.nio.file.Path dir = java.nio.file.Files.createTempDirectory("raftkv-sm");
        raftkv.storage.MemoryStorage storage = new raftkv.storage.MemoryStorage();
        raftkv.transport.TransportFactory none = (id, inbound) -> new Transport() {
            @Override public void send(String to, Message m) {}

            @Override public void close() {}
        };
        try (raftkv.kv.LsmStateMachine lsm = new raftkv.kv.LsmStateMachine(new raftkv.io.RealDisk(dir),
                raftkv.lsm.LsmStore.Options.tiny())) {
            ManualLoop loop = new ManualLoop();
            RaftNode n1 = new RaftNode("n1", List.of(), storage, lsm, RaftConfig.fast(), raftkv.core.Listener.NONE,
                    none, loop, new java.util.Random(1));
            n1.start();
            loop.drain();
            loop.fireTimers(); // a single node elects itself
            Check.equal(RaftNode.Role.LEADER, n1.status().role(), "n1 leads");
            CompletableFuture<byte[]> miss = n1.propose(KvStateMachine.cas(0, 0, "x", "b".getBytes(), "c".getBytes()));
            CompletableFuture<byte[]> hit = n1.propose(KvStateMachine.cas(0, 0, "x", null, "b".getBytes()));
            loop.drain();
            Check.isTrue(miss.getNow(null) == KvStateMachine.CAS_FAILED, "x is absent, so b -> c fails");
            Check.isTrue(hit.getNow(null) == KvStateMachine.CAS_OK, "absent -> b succeeds");
            lsm.store().flush(); // as a full memtable would: the LSM is now durable at the second write
            Check.isTrue(lsm.durableIndex() > storage.snapshotIndex(), "the LSM is ahead of the log's snapshot");
            n1.stop();
        }
        try (raftkv.kv.LsmStateMachine lsm = new raftkv.kv.LsmStateMachine(new raftkv.io.RealDisk(dir),
                raftkv.lsm.LsmStore.Options.tiny())) {
            ManualLoop loop = new ManualLoop();
            RaftNode n1 = new RaftNode("n1", List.of(), storage, lsm, RaftConfig.fast(), raftkv.core.Listener.NONE,
                    none, loop, new java.util.Random(1));
            n1.start();
            loop.drain();
            loop.fireTimers(); // elected again; its no-op commits and applies the rest of the log
            Check.equal(RaftNode.Role.LEADER, n1.status().role(), "n1 leads again");
            Check.equal(n1.status().lastLogIndex(), n1.status().lastApplied(), "log applied");
            Check.equal("b", new String(lsm.get("x")), "x after the restart");
            n1.stop();
        }
    }

    /**
     * The LSM flushed x=old at index 1, then the node ran with the in memory engine, which wrote x=new and y=1 and
     * compacted the log into a snapshot image at index 3. Back on the LSM engine, recover() only restored the image
     * into a machine with nothing durable, so the LSM stayed at index 1, the log went on from 3, and the node served
     * x=old with y missing.
     */
    @Test
    public void aRestartInstallsTheLogsSnapshotIntoAnLsmThatIsBehindIt() throws Exception {
        java.nio.file.Path dir = java.nio.file.Files.createTempDirectory("raftkv-sm");
        try (raftkv.kv.LsmStateMachine lsm = new raftkv.kv.LsmStateMachine(new raftkv.io.RealDisk(dir),
                raftkv.lsm.LsmStore.Options.tiny())) {
            lsm.apply(1, 1, KvStateMachine.put(0, 0, "x", "old".getBytes()));
            lsm.checkpoint(1, 1);
        }
        KvStateMachine memory = new KvStateMachine(); // the in memory engine's run on the same log
        memory.apply(1, 1, KvStateMachine.put(0, 0, "x", "old".getBytes()));
        memory.apply(2, 1, KvStateMachine.put(0, 0, "x", "new".getBytes()));
        memory.apply(3, 1, KvStateMachine.put(0, 0, "y", "1".getBytes()));
        raftkv.storage.MemoryStorage storage = new raftkv.storage.MemoryStorage();
        storage.setTermAndVote(1, null);
        storage.installSnapshot(3, 1, memory.checkpoint(3, 1));

        try (raftkv.kv.LsmStateMachine lsm = new raftkv.kv.LsmStateMachine(new raftkv.io.RealDisk(dir),
                raftkv.lsm.LsmStore.Options.tiny())) {
            Check.equal(1L, lsm.durableIndex(), "the LSM is behind the log's snapshot");
            ManualLoop loop = new ManualLoop();
            RaftNode n1 = new RaftNode("n1", List.of("n2", "n3"), storage, lsm, RaftConfig.fast(),
                    raftkv.core.Listener.NONE, (id, inbound) -> new Transport() {
                        @Override public void send(String to, Message m) {}

                        @Override public void close() {}
                    }, loop, new java.util.Random(1));
            n1.start();
            loop.drain();
            Check.equal(3L, n1.status().lastApplied(), "applied up to the snapshot");
            Check.equal("new", lsm.get("x") == null ? null : new String(lsm.get("x")), "x after the restart");
            Check.equal("1", lsm.get("y") == null ? null : new String(lsm.get("y")), "y after the restart");
            Check.equal(3L, lsm.durableIndex(), "the image is durable in the LSM");
            n1.stop();
        }
    }

    @Test
    public void aCommandTooLargeToReplicateIsRefused() throws Exception {
        try (Cluster c = new Cluster(3, 8)) {
            RaftNode leader = c.awaitLeader(2000);
            try {
                leader.propose(new byte[RaftNode.MAX_COMMAND_BYTES + 1]);
                throw new AssertionError("a command over the limit was accepted");
            } catch (IllegalArgumentException expected) {
                // refused before it reached the log
            }
            leader.propose(KvStateMachine.put(0, 0, "after", "ok".getBytes())).get(5, TimeUnit.SECONDS);
        }
    }

    @Test
    public void followersRedirectClients() {
        try (Cluster c = new Cluster(3, 8)) {
            RaftNode leader = c.awaitLeader(2000);
            Check.sleep(100);
            RaftNode follower = c.node(c.ids.stream().filter(id -> !id.equals(leader.id())).findFirst().orElseThrow());
            try {
                follower.propose(KvStateMachine.put(0, 0, "k", "v".getBytes())).get(1, TimeUnit.SECONDS);
                throw new AssertionError("follower accepted a write");
            } catch (java.util.concurrent.ExecutionException e) {
                Check.isTrue(e.getCause() instanceof NotLeaderException, "NotLeaderException");
                Check.equal(leader.id(), ((NotLeaderException) e.getCause()).leaderHint(), "hint names the leader");
            } catch (Exception e) {
                throw new AssertionError(e);
            }
        }
    }

    @Test
    public void rejoiningNodeDoesNotDisruptAHealthyLeader() {
        try (Cluster c = new Cluster(5, 9)) {
            RaftNode leader = c.awaitLeader(2000);
            c.put("k", "v", 1, 1, 2000);
            long term = leader.status().term();
            String loner = c.ids.stream().filter(id -> !id.equals(leader.id())).findFirst().orElseThrow();
            Set<String> rest = Set.copyOf(c.ids.stream().filter(id -> !id.equals(loner)).toList());
            c.partition(Set.of(loner), rest);
            Check.sleep(1000); // the loner times out repeatedly, but PreVote stops it from raising its term
            Check.equal(term, c.node(loner).status().term(), "isolated node did not inflate its term");
            c.net.heal();
            c.put("k", "v2", 1, 2, 2000);
            Check.equal(leader.id(), c.leader().id(), "leader kept its job");
            Check.equal(term, c.leader().status().term(), "no extra election");
            c.awaitConvergence(3000);
            c.assertSafe();
        }
    }

    @Test
    public void messagesFromOutsideTheClusterAreIgnored() {
        try (Cluster c = new Cluster(3, 10)) {
            RaftNode leader = c.awaitLeader(2000);
            String left = c.ids.stream().filter(id -> !id.equals(leader.id())).findFirst().orElseThrow();
            for (String id : c.ids) if (!id.equals(left)) c.crash(id);
            RaftNode alone = c.node(left);
            // A stranger (another cluster, a misconfigured node) grants every vote it sees asked for. With
            // its votes counted, a lone node of three would reach "two of three" and lead a cluster of one.
            Transport stranger = c.net.factory().connect("x1", m -> {});
            long deadline = System.currentTimeMillis() + 1000;
            while (System.currentTimeMillis() < deadline) {
                long term = alone.status().term();
                stranger.send(left, new Message.VoteReply(term, "x1", true, true));
                stranger.send(left, new Message.VoteReply(term, "x1", true, false));
                Check.isTrue(alone.status().role() != RaftNode.Role.LEADER, "a stranger's votes elected a leader");
                Check.sleep(2);
            }
            // Nor can a stranger claiming a higher term take over as its leader.
            long term = alone.status().term();
            stranger.send(left, new Message.AppendEntries(term + 5, "x1", 0, 0, List.of(), 0, 1));
            Check.sleep(50);
            Check.isTrue(alone.status().term() < term + 5, "term raised by a stranger");
            Check.isTrue(!"x1".equals(alone.status().leaderId()), "a stranger became the leader");
            stranger.close();
        }
    }
}
