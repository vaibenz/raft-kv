package raftkv.kv;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.OutputStream;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import raftkv.core.Listener;
import raftkv.core.NotLeaderException;
import raftkv.core.RaftConfig;
import raftkv.core.RaftNode;
import raftkv.core.StateMachine;
import raftkv.io.RealDisk;
import raftkv.lsm.LsmStore;
import raftkv.storage.FileStorage;
import raftkv.transport.TcpTransport;

/**
 * A key value server node: Raft over TCP, durable storage on disk, and an HTTP API for clients.
 *
 * <pre>
 * java -jar raftkv.jar --id n1 --data data/n1 \
 *      --cluster n1=127.0.0.1:7001:8001,n2=127.0.0.1:7002:8002,n3=127.0.0.1:7003:8003
 * </pre>
 *
 * Each cluster entry is {@code id=host:raftPort:httpPort}, and a node listens on its own host only. {@code --engine lsm} (the default) keeps the data in
 * the LSM tree under {@code data/sm}; {@code --engine memory} keeps it in a hash map and snapshots it whole. API:
 * {@code GET|HEAD|PUT|DELETE /kv/{key}} and {@code GET|HEAD /status}; HEAD answers like GET without the body. Requests sent to a follower are redirected
 * (HTTP 307) to the leader. Optional headers {@code X-Client-Id} and {@code X-Request-Seq} make retried
 * writes exactly once (a client id without a positive sequence number gets 400); a write older than the client's latest applied one gets 409. Values are capped at {@link #MAX_VALUE_BYTES}; a larger PUT gets 413. Keys are capped at {@link #MAX_KEY_BYTES}; a longer one gets 414. A key with a {@code .} or {@code ..} path segment gets 400.
 * The data directory is locked while the node runs, so a second node on it is refused.
 */
public final class KvServer implements AutoCloseable {
    public record NodeAddress(String host, int raftPort, int httpPort) {}

    /**
     * Largest value a PUT may carry. Every value is a Raft log entry that is fsynced, replicated to every follower
     * and kept until the next snapshot, so one unbounded request could stall the whole cluster or exhaust memory.
     */
    public static final int MAX_VALUE_BYTES = 1 << 20;

    /**
     * Longest key, in UTF-8 bytes after URL decoding. The JDK HTTP server accepts a request path of a few hundred
     * KB, and a key is copied into every log entry that writes it, every replica's map and the in memory index of
     * every LSM table that holds it, so it is capped far below the value cap. A longer key gets 414.
     */
    public static final int MAX_KEY_BYTES = 1024;

    /**
     * How long a request may take to arrive, headers and body. The JDK server closes a connection that sends nothing,
     * but by default never one that has begun a request: a client that sent half its headers, or a Content-Length and
     * part of the body, and then nothing, held a socket and a thread forever, so anyone who could reach the HTTP port
     * could use up the node's file descriptors, as the Raft port allowed before its first message timeout. The JDK
     * reads the setting once, when its first server is created, so it is set here, before any is; an explicit
     * -Dsun.net.httpserver.maxReqTime wins. The node's own waits on Raft come after the request has arrived.
     */
    public static final int MAX_REQUEST_SECONDS = 10;

    static {
        if (System.getProperty("sun.net.httpserver.maxReqTime") == null) {
            System.setProperty("sun.net.httpserver.maxReqTime", Integer.toString(MAX_REQUEST_SECONDS));
        }
    }

    private final String id;
    private final Map<String, NodeAddress> cluster;
    private final java.nio.channels.FileChannel lock;
    private final FileStorage storage;
    private final KvStore kv;
    private final StateMachine machine;
    private final RaftNode node;
    private final HttpServer http;

    public KvServer(String id, Map<String, NodeAddress> cluster, Path dataDir, RaftConfig config) throws IOException {
        this(id, cluster, dataDir, config, "lsm");
    }

    public KvServer(String id, Map<String, NodeAddress> cluster, Path dataDir, RaftConfig config, String engine)
            throws IOException {
        this.id = id;
        this.cluster = cluster;
        // Refused before anything is opened: these checks used to run after the Raft log had been created under
        // dataDir, so a mistyped id or engine left a stray data directory behind, with its files still open.
        NodeAddress self = cluster.get(id);
        if (self == null) throw new IllegalArgumentException("node " + id + " is not in the cluster list");
        if (!engine.equals("lsm") && !engine.equals("memory"))
            throw new IllegalArgumentException("unknown engine " + engine + " (use lsm or memory)");
        this.lock = lockDataDir(dataDir);
        try {
            this.storage = new FileStorage(dataDir.resolve("raft"));
        } catch (IOException | RuntimeException e) {
            lock.close();
            throw e;
        }
        if (engine.equals("lsm")) {
            LsmStateMachine lsm;
            try {
                lsm = new LsmStateMachine(new RealDisk(dataDir.resolve("sm")), LsmStore.Options.defaults());
            } catch (IOException | RuntimeException e) {
                storage.close();
                lock.close();
                throw e;
            }
            kv = lsm;
            machine = lsm;
        } else {
            KvStateMachine mem = new KvStateMachine();
            kv = mem;
            machine = mem;
        }
        // The LSM engine is its own snapshot: once the Raft log is compacted, the snapshot file keeps no image and the
        // data before that point lives only in data/sm. Opened with --engine memory, or with data/sm gone, the node
        // used to restore that empty image as the whole state, come up with every key before the snapshot missing
        // and serve the loss as answers. Refused here, with nothing deleted, so the right engine can still open it.
        if (storage.snapshotIndex() > machine.durableIndex() && storage.snapshotData().length == 0) {
            long snap = storage.snapshotIndex();
            closeStores();
            throw new IOException("the Raft log in " + dataDir.resolve("raft") + " was compacted up to index " + snap
                    + " into LSM tables that are not here (started with --engine " + engine
                    + ", or " + dataDir.resolve("sm") + " was removed): refusing to start without that data");
        }
        // The other way round: LSM tables that hold applied writes prove this node has voted and acknowledged log
        // entries, and a node that applied anything has a term of at least 1 on disk. With data/raft removed (or
        // its meta file), FileStorage made a fresh log at term 0, recover() moved its start up to the tables' index,
        // and the node rejoined with its vote and every entry it acknowledged past that index forgotten: it could
        // vote a second time in a term it had voted in, and an entry committed with its acknowledgement could be
        // lost. Refused, so the operator restores data/raft or wipes the whole node.
        if (storage.term() == 0 && machine.durableIndex() > 0) {
            long applied = machine.durableIndex();
            closeStores();
            throw new IOException(dataDir.resolve("sm") + " holds writes applied up to index " + applied
                    + ", but the Raft log in " + dataDir.resolve("raft")
                    + " has no term or vote (was it removed?): refusing to start with its votes and log forgotten");
        }
        try {
            Map<String, InetSocketAddress> raftAddrs = new LinkedHashMap<>();
            cluster.forEach((nid, a) -> raftAddrs.put(nid, new InetSocketAddress(a.host(), a.raftPort())));
            List<String> peers = new ArrayList<>(cluster.keySet());
            peers.remove(id);
            // Both ports on the node's own host, the address the other nodes and redirected clients use, not on every
            // interface: listed as 127.0.0.1, a node used to take Raft frames and writes from the whole network, and
            // the Raft port believes any sender about which peer it is.
            this.node = new RaftNode(id, peers, storage, machine, config, Listener.NONE, (nid, inbound) -> {
                try {
                    return new TcpTransport(nid, new InetSocketAddress(self.host(), self.raftPort()), raftAddrs, inbound);
                } catch (IOException e) {
                    throw new IllegalStateException("cannot bind Raft port " + self.host() + ":" + self.raftPort(), e);
                }
            });
            this.http = HttpServer.create(new InetSocketAddress(self.host(), self.httpPort()), 128);
        } catch (IOException | RuntimeException e) {
            // Such as the HTTP port being taken: close what is open, so the caller can retry on this data directory.
            closeStores();
            throw e;
        }
        http.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
        http.createContext("/kv/", this::handleKv);
        http.createContext("/status", this::handleStatus);
    }

    /**
     * The Raft port is bound here, not in the constructor, so a taken one fails now. That used to leave the HTTP port,
     * the Raft log, the LSM tables and the data directory lock open, and the node saying it was running, so neither the
     * port nor the directory could be used again in this process until close(). Now what the constructor opened is
     * closed before the error goes on.
     */
    public void start() {
        try {
            node.start();
        } catch (RuntimeException e) {
            stopHttp();
            node.stop();
            closeStores();
            throw e;
        }
        startHttp();
    }

    private boolean httpStarted, httpStopped;

    private synchronized void startHttp() {
        http.start();
        httpStarted = true;
    }

    /**
     * Releases the HTTP port, also when the server never started. The port is bound in the constructor, and its channel
     * is registered with the server's selector, which only closes it for real when its dispatcher thread runs: stop()
     * on a server that was never started left the port bound, so a node constructed and closed without start(), or
     * whose start failed, kept its HTTP port until a garbage collection. Started first, it closes now.
     */
    private synchronized void stopHttp() {
        if (httpStopped) return;
        httpStopped = true;
        if (!httpStarted) startHttp();
        http.stop(0);
    }

    public RaftNode node() {
        return node;
    }

    public KvStore store() {
        return kv;
    }

    @Override
    public void close() {
        stopHttp();
        node.stop();
        closeStores();
    }

    private boolean storesClosed;

    /** Once only: a failed start closes the stores, and main's shutdown hook calls close() after it all the same. */
    private synchronized void closeStores() {
        if (storesClosed) return;
        storesClosed = true;
        storage.close();
        if (machine instanceof AutoCloseable c) {
            try {
                c.close();
            } catch (Exception ignored) {
                // shutting down
            }
        }
        try {
            lock.close(); // releases the lock, last, once nothing in the directory is open any more
        } catch (IOException ignored) {
            // shutting down
        }
    }

    /**
     * Takes an exclusive lock on {@code dataDir/lock}, held until {@link #close()}. A second node started on a
     * directory in use, such as "cluster.sh restart n2" while n2 still runs, used to open the same Raft log and LSM
     * tables before it failed on the taken ports: on the way it cut off the log's last record if the running node
     * was halfway through writing it, and deleted any table the running node had written but not yet named in its
     * manifest. It is now refused before it opens anything. The lock is the operating system's, so it goes away
     * with the process, even after kill -9.
     */
    private static java.nio.channels.FileChannel lockDataDir(Path dataDir) throws IOException {
        new RealDisk(dataDir); // creates the directory, syncing the parent of each one it creates
        java.nio.channels.FileChannel ch = java.nio.channels.FileChannel.open(dataDir.resolve("lock"),
                java.nio.file.StandardOpenOption.CREATE, java.nio.file.StandardOpenOption.WRITE);
        try {
            if (ch.tryLock() != null) return ch;
        } catch (java.nio.channels.OverlappingFileLockException inThisProcess) {
            // held by another server in this JVM
        } catch (IOException | RuntimeException e) {
            ch.close();
            throw e;
        }
        ch.close();
        throw new IOException("data directory " + dataDir + " is in use by another running node");
    }

    // ------------------------------------------------------------------ HTTP handlers

    private void handleKv(HttpExchange ex) throws IOException {
        try {
            serveKv(ex);
        } catch (NotLeaderException e) {
            if (node.isRunning()) redirect(ex, e.leaderHint());
            else replyStopped(ex);
        } catch (TimeoutException e) {
            reply(ex, 503, "timed out waiting for the cluster\n");
        } catch (NumberFormatException e) {
            reply(ex, 400, "bad X-Client-Id or X-Request-Seq\n");
        } catch (RuntimeException e) {
            // Anything else, such as the LSM engine finding a corrupt block on a read. Left to the JDK server, the
            // exception closed the connection without a byte, so the client saw a broken connection and retried a
            // read that fails the same way every time. A 500 says the node itself is in trouble.
            System.err.println(id + ": " + ex.getRequestMethod() + " " + ex.getRequestURI().getRawPath() + " failed: " + e);
            reply(ex, 500, "internal error: " + e.getMessage() + "\n");
        } finally {
            ex.close();
        }
    }

    private void serveKv(HttpExchange ex) throws IOException, TimeoutException {
        // URI path decoding: "%20" is a space but "+" stays a plus. URLDecoder is for form bodies and would turn
        // "/kv/a+b" into the key "a b".
        String path = decodePath(ex.getRequestURI().getRawPath());
        if (path == null || !path.startsWith("/kv/")) {
            reply(ex, 400, "key is not valid UTF-8 once percent decoded\n");
            return;
        }
        String key = path.substring("/kv/".length());
        if (key.isEmpty()) {
            reply(ex, 400, "missing key\n");
            return;
        }
        if (hasDotSegment(key)) {
            reply(ex, 400, "key has a \".\" or \"..\" segment, which clients resolve differently\n");
            return;
        }
        if (key.getBytes(StandardCharsets.UTF_8).length > MAX_KEY_BYTES) {
            reply(ex, 414, "key longer than " + MAX_KEY_BYTES + " bytes\n");
            return;
        }
        if (repeated(ex, "X-Client-Id") || repeated(ex, "X-Request-Seq")) {
            // Only the first of each was read, while a proxy or a log may go by the last, so the request would be
            // deduplicated under an identity nobody can be sure of. Two different ids make the request ambiguous.
            reply(ex, 400, "X-Client-Id and X-Request-Seq may each be sent once\n");
            return;
        }
        long clientId = header(ex, "X-Client-Id", 0);
        long seq = header(ex, "X-Request-Seq", 0);
        if (clientId != 0 && seq <= 0) {
            // Without a sequence number every write would carry seq 0, so each one after the first looks like a
            // retry of it: it is skipped and still answered 200.
            reply(ex, 400, "X-Client-Id needs a positive X-Request-Seq\n");
            return;
        }
        if (clientId == 0 && ex.getRequestHeaders().getFirst("X-Request-Seq") != null) {
            // Client id 0 opts out of deduplication, so a sequence number without an id was accepted and ignored:
            // the client believed its retries were exactly once while each one was applied again.
            reply(ex, 400, "X-Request-Seq needs a nonzero X-Client-Id\n");
            return;
        }
        switch (ex.getRequestMethod()) {
            case "GET", "HEAD" -> { // HEAD: the same status and Content-Length, no body (see reply)
                await(node.readBarrier(), 3);
                byte[] v = kv.get(key);
                if (v == null) {
                    reply(ex, 404, "not found\n");
                } else {
                    // A value is whatever bytes a client stored. Sent with no type, a browser opening /kv/x sniffed
                    // a stored "<script>..." as HTML and ran it with the node's origin; now it is only ever bytes.
                    ex.getResponseHeaders().set("Content-Type", "application/octet-stream");
                    reply(ex, 200, v);
                }
            }
            case "PUT" -> {
                byte[] value = readValue(ex);
                if (value == null) {
                    reply(ex, 413, "value larger than " + MAX_VALUE_BYTES + " bytes\n");
                    return;
                }
                byte[] r = await(node.propose(KvStateMachine.put(clientId, seq, key, value)), 5);
                if (KvStateMachine.isStale(r)) replyStale(ex);
                else reply(ex, 200, "OK\n");
            }
            case "DELETE" -> {
                byte[] r = await(node.propose(KvStateMachine.delete(clientId, seq, key)), 5);
                if (KvStateMachine.isStale(r)) {
                    replyStale(ex);
                    return;
                }
                boolean deleted = r.length > 0; // KvStateMachine.DELETED, or empty if the key was absent
                reply(ex, deleted ? 200 : 404, deleted ? "deleted\n" : "not found\n");
            }
            default -> {
                ex.getResponseHeaders().set("Allow", "GET, HEAD, PUT, DELETE");
                reply(ex, 405, "method not allowed\n");
            }
        }
    }

    /**
     * The client already had a write with a higher X-Request-Seq applied, so this older one was skipped. Saying 200
     * here would tell the client a write took effect when it did not.
     */
    private static void replyStale(HttpExchange ex) throws IOException {
        reply(ex, 409, "stale request: a newer X-Request-Seq from this client was already applied\n");
    }

    /**
     * {@code GET /status} (and HEAD) only. The JDK server hands a context every path that starts with its name, so
     * "/statusx" and "/status/anything" used to be answered as /status, and so did a PUT or DELETE: a client that
     * mistyped "/status" for "/kv/status" was told 200 with the node's JSON instead of being told it wrote nothing.
     */
    private void handleStatus(HttpExchange ex) throws IOException {
        try (ex) {
            if (!ex.getRequestURI().getRawPath().equals("/status")) {
                reply(ex, 404, "not found\n");
                return;
            }
            if (!ex.getRequestMethod().equals("GET") && !ex.getRequestMethod().equals("HEAD")) {
                ex.getResponseHeaders().set("Allow", "GET, HEAD");
                reply(ex, 405, "method not allowed\n");
                return;
            }
            if (!node.isRunning()) {
                replyStopped(ex);
                return;
            }
            RaftNode.Status s = node.status();
            // In the root locale: the default one comes from LANG, and under ar_EG or fa_IR %d writes Arabic or Persian
            // digits, which no JSON parser takes as a number.
            String json = String.format(java.util.Locale.ROOT,
                    "{\"id\":\"%s\",\"role\":\"%s\",\"term\":%d,\"leader\":%s,\"commitIndex\":%d,"
                            + "\"lastApplied\":%d,\"lastLogIndex\":%d,\"snapshotIndex\":%d,\"keys\":%d}%n",
                    s.id(), s.role(), s.term(), s.leaderId() == null ? "null" : "\"" + s.leaderId() + "\"",
                    s.commitIndex(), s.lastApplied(), s.lastLogIndex(), s.snapshotIndex(), kv.size());
            ex.getResponseHeaders().set("Content-Type", "application/json");
            reply(ex, 200, json);
        }
    }

    /**
     * The node stopped itself after a storage failure (see RaftNode.safely) while the process and its HTTP port live
     * on. It used to answer every request 503 "no leader elected yet" with Retry-After: 1, so a client pointed at it
     * retried forever, and /status 200 with the role it last had, so a node that died as leader still read LEADER next
     * to the real one. Retrying here cannot help, so there is no Retry-After, and /status is no longer a healthy 200.
     */
    private void replyStopped(HttpExchange ex) throws IOException {
        reply(ex, 503, "node " + id + " has stopped after a storage failure, see its log; use another node\n");
    }

    private void redirect(HttpExchange ex, String leader) throws IOException {
        NodeAddress a = leader == null ? null : cluster.get(leader);
        if (a == null) {
            ex.getResponseHeaders().set("Retry-After", "1");
            reply(ex, 503, "no leader elected yet, retry\n");
            return;
        }
        // The raw path and query, not the whole request URI: a client that sent the absolute form ("GET
        // http://follower/kv/x") would otherwise get the follower's URI pasted after the leader's address.
        java.net.URI uri = ex.getRequestURI();
        String query = uri.getRawQuery() == null ? "" : "?" + uri.getRawQuery();
        ex.getResponseHeaders().set("Location", "http://" + a.host() + ":" + a.httpPort() + uri.getRawPath() + query);
        reply(ex, 307, "redirecting to leader " + leader + "\n");
    }

    /**
     * Waits for the node. On a timeout the future is cancelled, which tells the node nobody is waiting any more: a
     * read barrier the leader cannot confirm is then dropped instead of kept until leadership changes. A write may
     * still commit after its future is cancelled, which is why clients retry with the same X-Request-Seq.
     */
    private static <T> T await(CompletableFuture<T> f, int seconds) throws TimeoutException {
        try {
            return f.get(seconds, TimeUnit.SECONDS);
        } catch (TimeoutException e) {
            f.cancel(false);
            throw e;
        } catch (ExecutionException e) {
            if (e.getCause() instanceof RuntimeException re) throw re;
            throw new IllegalStateException(e.getCause());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new TimeoutException("interrupted");
        }
    }

    /**
     * How much of an unread body is read and thrown away before an answer goes out. Answering with the body still
     * unread makes the HTTP server close the connection with the client's bytes in its receive buffer, which sends
     * a TCP reset, and the reset can destroy the answer before the client reads it: the client sees a broken
     * connection instead of a clear answer. A body declared longer than the value cap plus this is not worth
     * reading; that connection just closes.
     */
    static final long MAX_DRAIN_BYTES = 16L << 20;

    /**
     * The request body, or null if it is over {@link #MAX_VALUE_BYTES}. Never buffers more than the cap. What is
     * left of an oversized body is drained by {@link #reply}, as for every other answer.
     */
    private static byte[] readValue(HttpExchange ex) throws IOException {
        if (declaredLength(ex) > MAX_VALUE_BYTES) return null; // over the cap before reading a byte
        byte[] value = ex.getRequestBody().readNBytes(MAX_VALUE_BYTES + 1); // chunked bodies declare no length
        return value.length <= MAX_VALUE_BYTES ? value : null;
    }

    /**
     * The Content-Length, or -1 if none was sent. By value, not by digit count: a length with leading zeros
     * ("0000000000000000000005", which the JDK server accepts) was taken as over the cap from its 22 digits alone,
     * and a 5 byte value was answered 413.
     */
    private static long declaredLength(HttpExchange ex) {
        String declared = ex.getRequestHeaders().getFirst("Content-Length");
        try {
            return declared == null ? -1 : Long.parseLong(declared);
        } catch (NumberFormatException e) {
            return Long.MAX_VALUE; // too many digits for a long: certainly over the cap
        }
    }

    /**
     * Reads and drops what is left of the request body before any answer goes out (see {@link #MAX_DRAIN_BYTES}).
     * Only the 413 used to do this, so a PUT refused for its key (414, or 400 for a dot segment) or its headers
     * still had its whole value unread, and about one such answer in six was lost to the reset. A body declared
     * too large to be worth reading is left alone and its connection just closes.
     */
    private static void drainBody(HttpExchange ex) throws IOException {
        if (declaredLength(ex) > MAX_VALUE_BYTES + MAX_DRAIN_BYTES) return;
        discard(ex.getRequestBody(), MAX_VALUE_BYTES + MAX_DRAIN_BYTES);
    }

    /** Reads and drops up to limit bytes, through a small buffer, so nothing large is ever held in memory. */
    private static void discard(InputStream in, long limit) throws IOException {
        byte[] buf = new byte[64 * 1024];
        for (long left = limit; left > 0; ) {
            int n = in.read(buf, 0, (int) Math.min(buf.length, left));
            if (n < 0) return;
            left -= n;
        }
    }

    /**
     * Percent decodes a raw URI path as UTF-8, or returns null if the bytes are not valid UTF-8. URI.getPath()
     * turns every malformed sequence into U+FFFD, so "/kv/%FF" and "/kv/%FE" would both be stored under the
     * key "\uFFFD" and overwrite each other.
     *
     * <p>The JDK server reads the request line one byte per char, so a client that sends "café" unescaped (curl
     * does) hands us the chars U+00C3 U+00A9 for the bytes C3 A9. Those chars are the bytes, and go in as they are:
     * encoding them to UTF-8 again stored the key "cafÃ©", which a GET of /kv/caf%C3%A9 could never find. A char
     * above U+00FF cannot have come off the wire.
     */
    static String decodePath(String raw) {
        java.io.ByteArrayOutputStream bytes = new java.io.ByteArrayOutputStream(raw.length());
        for (int i = 0; i < raw.length(); i++) {
            char c = raw.charAt(i);
            if (c == '%') {
                if (i + 2 >= raw.length()) return null;
                int hi = Character.digit(raw.charAt(i + 1), 16), lo = Character.digit(raw.charAt(i + 2), 16);
                if (hi < 0 || lo < 0) return null;
                bytes.write(hi << 4 | lo);
                i += 2;
            } else {
                if (c > 0xff) return null;
                bytes.write(c);
            }
        }
        try {
            return StandardCharsets.UTF_8.newDecoder()
                    .onMalformedInput(java.nio.charset.CodingErrorAction.REPORT)
                    .onUnmappableCharacter(java.nio.charset.CodingErrorAction.REPORT)
                    .decode(java.nio.ByteBuffer.wrap(bytes.toByteArray())).toString();
        } catch (java.nio.charset.CharacterCodingException e) {
            return null;
        }
    }

    /**
     * True if a "/" separated segment of the key is "." or "..". curl, browsers and proxies remove such segments
     * before a request is sent (RFC 3986 section 5.2.4), while other clients send the path as written. So "PUT
     * /kv/a/../b" from one client stored the key "a/../b", and the same URL from curl read or overwrote "b": one
     * URL, two keys, depending on the client. Refused, as decoded, so "%2E%2E" cannot slip past either.
     */
    static boolean hasDotSegment(String key) {
        for (String seg : key.split("/", -1))
            if (seg.equals(".") || seg.equals("..")) return true;
        return false;
    }

    /** True if the header was sent more than once, either as two lines or as one comma separated line. */
    private static boolean repeated(HttpExchange ex, String name) {
        List<String> values = ex.getRequestHeaders().get(name);
        return values != null && (values.size() > 1 || values.get(0).contains(","));
    }

    private static long header(HttpExchange ex, String name, long dflt) {
        String v = ex.getRequestHeaders().getFirst(name);
        return v == null ? dflt : Long.parseLong(v);
    }

    private static void reply(HttpExchange ex, int status, String body) throws IOException {
        // The messages are plain text, and an error can echo part of the request (a 500 carries the exception's
        // message), so it must not be read as HTML either. /status sets its own JSON type first.
        if (!ex.getResponseHeaders().containsKey("Content-Type")) {
            ex.getResponseHeaders().set("Content-Type", "text/plain; charset=utf-8");
        }
        reply(ex, status, body.getBytes(StandardCharsets.UTF_8));
    }

    /**
     * A HEAD exchange gets the headers GET would get, Content-Length included, and no body (RFC 9110 section 9.3.2).
     * The JDK server must be given -1 for HEAD, or it logs a warning and drops the length, so the header is set here.
     * That includes a length of 0: GET of an empty value says "Content-Length: 0", and HEAD used to send no length.
     */
    private static void reply(HttpExchange ex, int status, byte[] body) throws IOException {
        drainBody(ex);
        ex.getResponseHeaders().set("X-Content-Type-Options", "nosniff"); // the type above is the only one to use
        if (ex.getRequestMethod().equals("HEAD")) {
            ex.getResponseHeaders().set("Content-Length", Integer.toString(body.length));
            ex.sendResponseHeaders(status, -1);
            return;
        }
        ex.sendResponseHeaders(status, body.length == 0 ? -1 : body.length);
        try (OutputStream out = ex.getResponseBody()) {
            out.write(body);
        }
    }

    // ------------------------------------------------------------------ command line

    /**
     * Parses {@code id=host:raftPort:httpPort,...}. Every node must be started with the same list, so a mistake
     * here is refused with a message rather than tolerated: a repeated id used to overwrite the earlier entry,
     * which quietly shrinks the cluster and changes what a majority is, and a short entry failed with an
     * ArrayIndexOutOfBoundsException. Ids are letters, digits, '.', '_' and '-': an id goes into the /status JSON
     * as is, and "n1 = host:..." used to give the id "n1 " and the host " host", which never resolves. No two
     * nodes may share a host and port (Raft or HTTP): a copy pasted entry such as n3=h:7002:8003 next to
     * n2=h:7002:8002 sent n3's Raft traffic to n2, and the second node to start failed to bind. An empty entry is
     * refused wherever it is: split(",") dropped trailing ones, so "n1=...,n2=...," from a list built as
     * "$N1,$N2,$N3" with N3 unset started a node that believed in a two node cluster, while ",n1=..." was refused.
     */
    public static Map<String, NodeAddress> parseCluster(String spec) {
        Map<String, NodeAddress> m = new LinkedHashMap<>();
        Map<String, String> endpoints = new java.util.HashMap<>(); // "host:port" -> the node that uses it
        for (String part : spec.split(",", -1)) {
            String entry = part.trim();
            String[] kv = entry.split("=", 2);
            String[] hp = kv.length == 2 ? kv[1].split(":", -1) : new String[0];
            if (kv[0].isEmpty() || hp.length != 3 || hp[0].isEmpty()) {
                throw new IllegalArgumentException("bad cluster entry '" + entry + "', want id=host:raftPort:httpPort");
            }
            if (!kv[0].matches("[A-Za-z0-9._-]+")) {
                throw new IllegalArgumentException("bad node id '" + kv[0] + "' in cluster entry '" + entry
                        + "', use letters, digits, '.', '_' or '-'");
            }
            if (!hp[0].matches("[A-Za-z0-9.-]+")) {
                throw new IllegalArgumentException("bad host '" + hp[0] + "' in cluster entry '" + entry + "'");
            }
            NodeAddress a = new NodeAddress(hp[0], port(hp[1], entry), port(hp[2], entry));
            if (a.raftPort() == a.httpPort()) {
                throw new IllegalArgumentException("node " + kv[0] + " uses port " + a.raftPort() + " for both Raft and HTTP");
            }
            if (m.putIfAbsent(kv[0], a) != null) {
                throw new IllegalArgumentException("node " + kv[0] + " is listed twice in the cluster");
            }
            for (int port : new int[] {a.raftPort(), a.httpPort()}) {
                String endpoint = a.host().toLowerCase(java.util.Locale.ROOT) + ":" + port;
                String other = endpoints.putIfAbsent(endpoint, kv[0]);
                if (other != null) {
                    throw new IllegalArgumentException("nodes " + other + " and " + kv[0] + " both use " + endpoint);
                }
            }
        }
        return m;
    }

    private static int port(String s, String entry) {
        try {
            int p = Integer.parseInt(s);
            if (p >= 1 && p <= 65535) return p;
        } catch (NumberFormatException ignored) {
            // reported below
        }
        throw new IllegalArgumentException("bad port '" + s + "' in cluster entry '" + entry + "'");
    }

    private static final List<String> OPTIONS = List.of("--id", "--cluster", "--data", "--engine");

    /**
     * Reads {@code --name value} pairs. Unknown, repeated or valueless options are refused: they used to be
     * skipped, and a typo such as {@code --date /mnt/n1} then started the node on the default data directory,
     * empty, so it came back having forgotten its log and the vote it cast in its current term.
     */
    public static Map<String, String> parseOptions(String[] args) {
        Map<String, String> opts = new LinkedHashMap<>();
        for (int i = 0; i < args.length; i += 2) {
            String name = args[i];
            if (!OPTIONS.contains(name)) throw new IllegalArgumentException("unknown option " + name);
            if (i + 1 >= args.length || args[i + 1].isEmpty()) throw new IllegalArgumentException(name + " needs a value");
            if (opts.putIfAbsent(name, args[i + 1]) != null) throw new IllegalArgumentException(name + " given twice");
        }
        if (!opts.containsKey("--id") || !opts.containsKey("--cluster")) {
            throw new IllegalArgumentException("--id and --cluster are required");
        }
        String engine = opts.get("--engine");
        if (engine != null && !engine.equals("lsm") && !engine.equals("memory")) {
            throw new IllegalArgumentException("unknown engine " + engine + " (use lsm or memory)");
        }
        return opts;
    }

    /**
     * Every mistake on the command line is reported as a usage error before anything is opened. A bad --cluster
     * or an --id missing from it used to escape as a stack trace, and an unknown --engine was only noticed after
     * the Raft log had already been created in the data directory.
     */
    public static void main(String[] args) throws Exception {
        Map<String, String> opts;
        Map<String, NodeAddress> cluster;
        try {
            opts = parseOptions(args);
            cluster = parseCluster(opts.get("--cluster"));
            if (!cluster.containsKey(opts.get("--id"))) {
                throw new IllegalArgumentException("node " + opts.get("--id") + " is not in the cluster list");
            }
        } catch (IllegalArgumentException e) {
            System.err.println("raftkv: " + e.getMessage());
            System.err.println("usage: java -jar raftkv.jar --id n1 --cluster n1=host:raftPort:httpPort,... "
                    + "[--data dir] [--engine lsm|memory]");
            System.exit(2);
            return;
        }
        String id = opts.get("--id");
        Path data = Path.of(opts.getOrDefault("--data", "data/" + id));
        KvServer server = new KvServer(id, cluster, data, RaftConfig.defaults(),
                opts.getOrDefault("--engine", "lsm"));
        Runtime.getRuntime().addShutdownHook(new Thread(server::close));
        try {
            server.start();
        } catch (IllegalStateException e) { // the Raft port is taken: said in one line, not as a stack trace
            System.err.println("raftkv: " + e.getMessage() + (e.getCause() == null ? "" : ": " + e.getCause().getMessage()));
            System.exit(1);
            return;
        }
        NodeAddress self = server.cluster.get(id);
        System.out.printf("node %s: raft on :%d, http on :%d, data in %s%n", id, self.raftPort(), self.httpPort(),
                data.toAbsolutePath());
    }
}
