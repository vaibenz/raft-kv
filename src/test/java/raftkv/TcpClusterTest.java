package raftkv;

import java.io.IOException;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import raftkv.core.RaftConfig;
import raftkv.core.RaftNode;
import raftkv.kv.KvServer;
import raftkv.kv.KvServer.NodeAddress;
import raftkv.transport.TcpTransport;

/** End to end: real TCP between nodes, real fsync to disk, and the HTTP client API. */
public class TcpClusterTest {
    private static int freePort() throws IOException {
        try (ServerSocket s = new ServerSocket(0)) {
            return s.getLocalPort();
        }
    }

    /** Sends raw request bytes and returns the response head, so a test controls the exact request line. */
    private static String rawRequest(int port, String request) throws IOException {
        try (java.net.Socket s = new java.net.Socket("127.0.0.1", port)) {
            s.setSoTimeout(5000);
            // One byte per char, so a test can send raw bytes from 0x80 up the way curl sends an unescaped "é".
            s.getOutputStream().write(request.getBytes(java.nio.charset.StandardCharsets.ISO_8859_1));
            String all = new String(s.getInputStream().readAllBytes(), java.nio.charset.StandardCharsets.ISO_8859_1);
            int end = all.indexOf("\r\n\r\n");
            return end < 0 ? all : all.substring(0, end + 2);
        }
    }

    @Test
    public void parsesTheClusterListAndRefusesMistakes() {
        Map<String, NodeAddress> m = KvServer.parseCluster("n1=127.0.0.1:7001:8001, n2=10.0.0.2:7002:8002");
        Check.equal(java.util.List.of("n1", "n2"), java.util.List.copyOf(m.keySet()), "ids in order");
        Check.equal(new NodeAddress("10.0.0.2", 7002, 8002), m.get("n2"), "second node");
        Check.equal(2, KvServer.parseCluster("n1=a:7001:8001,n2=b:7001:8001").size(), "same ports on other hosts");
        Check.equal(java.util.List.of("node-1.a_b"), java.util.List.copyOf(
                KvServer.parseCluster("node-1.a_b=kv-1.example.com:7001:8001").keySet()), "dots, dashes and underscores");
        for (String bad : new String[] {
                "n1=a:1:2,n2=b:3:4,n2=c:5:6", // a repeated id would silently replace the earlier node
                "n1=a:7001", "n1", "=a:1:2", "n1=:1:2", "n1=a:1:2:3",
                "n1=a:x:2", "n1=a:0:2", "n1=a:1:70000", "n1=a:7001:7001",
                "n1 = a:1:2", "n1=a :1:2", // spaces around '=' or ':' end up in the id or the host
                "n\"1=a:1:2", "n\\1=a:1:2", // would break the /status JSON
                "n1=a/b:1:2", "n1=user@a:1:2",
                "n1=a:1:2,n2=a:1:3", // two nodes on one Raft port: one node's traffic reaches the other
                "n1=a:1:2,n2=A:3:2", // the same HTTP endpoint (host names are case insensitive)
                "n1=a:1:2,n2=a:2:3", // one node's Raft port is another's HTTP port
                "n1=a:1:2,n2=b:3:4,", "n1=a:1:2,,n2=b:3:4", ",n1=a:1:2"}) { // an empty entry: a node left out
            try {
                KvServer.parseCluster(bad);
                throw new AssertionError("accepted " + bad);
            } catch (IllegalArgumentException expected) {
                Check.isTrue(expected.getMessage() != null && !expected.getMessage().isEmpty(), "message for " + bad);
            }
        }
    }

    /** Files under dir this process holds open, read from /proc on Linux; -1 where that is not available. */
    private static long openFilesUnder(Path dir) throws IOException {
        Path fds = Path.of("/proc/self/fd");
        if (!Files.isDirectory(fds)) return -1;
        long n = 0;
        try (var list = Files.list(fds)) {
            for (Path fd : (Iterable<Path>) list::iterator) {
                try {
                    if (Files.readSymbolicLink(fd).startsWith(dir)) n++;
                } catch (IOException gone) {
                    // closed while we listed
                }
            }
        }
        return n;
    }

    /**
     * A bad id or engine is refused before the data directory is touched, and a node whose HTTP port is taken
     * closes the Raft log and LSM tables it had opened, so the same directory can be opened again once it is free.
     */
    @Test
    public void aServerThatCannotStartLeavesNothingOpen() throws Exception {
        Path base = Files.createTempDirectory("raftkv-start").toRealPath();
        Map<String, NodeAddress> cluster = Map.of("n1", new NodeAddress("127.0.0.1", freePort(), freePort()));
        for (String[] bad : new String[][] {{"n9", "lsm"}, {"n1", "rocksdb"}}) {
            try {
                new KvServer(bad[0], cluster, base.resolve("d"), RaftConfig.defaults(), bad[1]).close();
                throw new AssertionError("accepted id " + bad[0] + " engine " + bad[1]);
            } catch (IllegalArgumentException expected) {
                Check.isTrue(!Files.exists(base.resolve("d")), "nothing created for id " + bad[0] + " engine " + bad[1]);
            }
        }
        Path dir = base.resolve("n1");
        try (KvServer first = new KvServer("n1", cluster, dir, RaftConfig.defaults())) {
            first.start();
            Check.eventually(() -> first.node().status().role() == RaftNode.Role.LEADER, 5000, "single node leader");
            Check.equal(200, call("PUT", cluster.get("n1").httpPort(), "/kv/x", "1").statusCode(), "put");
        }
        long before = openFilesUnder(dir);
        try (ServerSocket taken = new ServerSocket(cluster.get("n1").httpPort())) {
            Check.isTrue(taken.isBound(), "port taken");
            new KvServer("n1", cluster, dir, RaftConfig.defaults()).close();
            throw new AssertionError("started on a taken HTTP port");
        } catch (java.net.BindException expected) {
            // refused
        }
        if (before >= 0) Check.equal(before, openFilesUnder(dir), "files still open after the failed start");
        try (KvServer again = new KvServer("n1", cluster, dir, RaftConfig.defaults())) {
            again.start();
            Check.eventually(() -> again.store().get("x") != null, 5000, "data back after the failed start");
        }
    }

    /**
     * A node closed without ever being started frees its HTTP port, which the constructor binds. The JDK server only
     * really closes a channel registered with its selector once its dispatcher thread runs, so stop() on a server that
     * never started left the port bound until a garbage collection, and opening the same node again failed with
     * "Address already in use".
     */
    @Test
    public void aServerClosedWithoutStartingFreesItsHttpPort() throws Exception {
        Path dir = Files.createTempDirectory("raftkv-nostart").toRealPath().resolve("n1");
        Map<String, NodeAddress> cluster = Map.of("n1", new NodeAddress("127.0.0.1", freePort(), freePort()));
        for (int i = 0; i < 3; i++) new KvServer("n1", cluster, dir, RaftConfig.defaults()).close();
        try (KvServer again = new KvServer("n1", cluster, dir, RaftConfig.defaults())) {
            again.start();
            Check.eventually(() -> again.node().status().role() == RaftNode.Role.LEADER, 5000, "leader");
            Check.equal(200, call("PUT", cluster.get("n1").httpPort(), "/kv/x", "1").statusCode(), "put");
        }
    }

    /**
     * The Raft port is only bound when the node starts, so a taken one fails start(), not the constructor. That
     * failure used to leave the HTTP port, the Raft log, the LSM tables and the data directory lock open, so the same
     * node could not be opened again in this process (the HTTP port taken, the directory "in use by another running
     * node") until close(), and the node said it was running. Now start() closes what the constructor opened, and a close() after it, such as main's shutdown hook,
     * does nothing more.
     */
    @Test
    public void aServerWhoseRaftPortIsTakenLeavesNothingOpen() throws Exception {
        Path dir = Files.createTempDirectory("raftkv-raftport").toRealPath().resolve("n1");
        Map<String, NodeAddress> cluster = Map.of("n1", new NodeAddress("127.0.0.1", freePort(), freePort()));
        KvServer failed = new KvServer("n1", cluster, dir, RaftConfig.defaults());
        try (ServerSocket taken = new ServerSocket()) {
            taken.bind(new java.net.InetSocketAddress("127.0.0.1", cluster.get("n1").raftPort()));
            try {
                failed.start();
                throw new AssertionError("started on a taken Raft port");
            } catch (IllegalStateException expected) {
                Check.isTrue(expected.getMessage().contains("cannot bind Raft port"), expected.getMessage());
            }
        }
        Check.isTrue(!failed.node().isRunning(), "a node that could not start says it is not running");
        if (openFilesUnder(dir) >= 0) Check.equal(0L, openFilesUnder(dir), "files still open after the failed start");
        failed.close(); // as main's shutdown hook does: nothing left to close, and nothing thrown
        try (KvServer again = new KvServer("n1", cluster, dir, RaftConfig.defaults())) {
            again.start();
            Check.eventually(() -> again.node().status().role() == RaftNode.Role.LEADER, 5000, "leader after the failed start");
            Check.equal(200, call("PUT", cluster.get("n1").httpPort(), "/kv/x", "1").statusCode(), "put");
        }
    }

    /**
     * A node listens on the host it is listed under, not on every interface. Listed as 127.0.0.1, as in
     * scripts/cluster.sh, it used to accept Raft frames and HTTP writes from anyone on the network, and the Raft port
     * takes any sender's word for which peer it is, so a stranger could pose as the leader of a higher term. Checked
     * from this machine's first non loopback IPv4 address; skipped where it has none.
     */
    @Test
    public void aNodeListensOnlyOnItsOwnHost() throws Exception {
        java.net.InetAddress outside = null;
        for (java.net.NetworkInterface nic : java.util.Collections.list(java.net.NetworkInterface.getNetworkInterfaces()))
            for (java.net.InetAddress a : java.util.Collections.list(nic.getInetAddresses()))
                if (outside == null && a instanceof java.net.Inet4Address && !a.isLoopbackAddress()) outside = a;
        if (outside == null) return;
        Path dir = Files.createTempDirectory("raftkv-bind").toRealPath();
        Map<String, NodeAddress> cluster = Map.of("n1", new NodeAddress("127.0.0.1", freePort(), freePort()));
        try (KvServer s = new KvServer("n1", cluster, dir, RaftConfig.defaults())) {
            s.start();
            Check.eventually(() -> s.node().status().role() == RaftNode.Role.LEADER, 5000, "single node leader");
            Check.equal(200, call("PUT", cluster.get("n1").httpPort(), "/kv/x", "1").statusCode(), "put on its host");
            for (int port : new int[] {cluster.get("n1").raftPort(), cluster.get("n1").httpPort()}) {
                try (java.net.Socket sock = new java.net.Socket()) {
                    sock.connect(new java.net.InetSocketAddress(outside, port), 1000);
                    throw new AssertionError("port " + port + " reachable on " + outside.getHostAddress());
                } catch (java.net.ConnectException | java.net.SocketTimeoutException expected) {
                    // not listening there
                }
            }
        }
    }

    /**
     * A second node on a data directory in use is refused before it opens anything there, even with ports of its own,
     * and the running node carries on. It used to open the same log and tables as the running node, where it could cut
     * off a record being written and delete a table not yet in the manifest.
     */
    @Test
    public void aSecondNodeOnADataDirectoryInUseIsRefused() throws Exception {
        Path dir = Files.createTempDirectory("raftkv-lock").toRealPath();
        Map<String, NodeAddress> cluster = Map.of("n1", new NodeAddress("127.0.0.1", freePort(), freePort()));
        Map<String, NodeAddress> elsewhere = Map.of("n1", new NodeAddress("127.0.0.1", freePort(), freePort()));
        int port = cluster.get("n1").httpPort();
        try (KvServer running = new KvServer("n1", cluster, dir, RaftConfig.defaults())) {
            running.start();
            Check.eventually(() -> running.node().status().role() == RaftNode.Role.LEADER, 5000, "single node leader");
            Check.equal(200, call("PUT", port, "/kv/x", "1").statusCode(), "put");
            for (String engine : new String[] {"lsm", "memory"}) {
                try {
                    new KvServer("n1", elsewhere, dir, RaftConfig.defaults(), engine).close();
                    throw new AssertionError("a second " + engine + " node started on a data directory in use");
                } catch (IOException expected) {
                    Check.isTrue(expected.getMessage().contains("in use"), "says why: " + expected.getMessage());
                }
            }
            Check.equal(200, call("PUT", port, "/kv/y", "2").statusCode(), "the running node still writes");
            Check.equal("1", call("GET", port, "/kv/x", null).body(), "and still reads");
        }
        try (KvServer again = new KvServer("n1", cluster, dir, RaftConfig.defaults())) { // the lock went with it
            again.start();
            Check.eventually(() -> again.store().get("y") != null, 5000, "data back after a clean stop");
        }
    }

    /**
     * Once the LSM engine's log is compacted, the snapshot keeps no image: the data before it is in data/sm only.
     * Reopening with --engine memory, or after data/sm is lost, used to start with those keys silently gone.
     */
    @Test
    public void refusesALogCompactedIntoLsmTablesThatAreNotThere() throws Exception {
        Map<String, NodeAddress> cluster = Map.of("n1", new NodeAddress("127.0.0.1", freePort(), freePort()));
        Path dir = Files.createTempDirectory("raftkv-engine").toRealPath();
        RaftConfig compactOften = new RaftConfig(150, 300, 50, 512, 5);
        try (KvServer s = new KvServer("n1", cluster, dir, compactOften, "lsm")) {
            s.start();
            Check.eventually(() -> s.node().status().role() == RaftNode.Role.LEADER, 5000, "leader elected");
            int port = cluster.get("n1").httpPort();
            for (int i = 0; i < 12; i++) Check.equal(200, call("PUT", port, "/kv/k" + i, "v" + i).statusCode(), "put k" + i);
            Check.eventually(() -> s.node().status().snapshotIndex() > 0, 5000, "log compacted");
        }
        long before = openFilesUnder(dir);
        try {
            new KvServer("n1", cluster, dir, compactOften, "memory").close();
            throw new AssertionError("started the memory engine on a log compacted into LSM tables");
        } catch (IOException expected) {
            Check.isTrue(expected.getMessage().contains("compacted"), "says why: " + expected.getMessage());
        }
        if (before >= 0) Check.equal(before, openFilesUnder(dir), "files left open by the refused start");
        try (KvServer s = new KvServer("n1", cluster, dir, compactOften, "lsm")) { // the right engine still works
            s.start();
            Check.eventually(() -> s.store().get("k0") != null && s.store().get("k11") != null, 5000, "data intact");
        }
        try (var files = Files.walk(dir.resolve("sm"))) {
            for (Path p : (Iterable<Path>) files.sorted(java.util.Comparator.reverseOrder())::iterator) Files.delete(p);
        }
        try {
            new KvServer("n1", cluster, dir, compactOften, "lsm").close();
            throw new AssertionError("started the LSM engine with its tables gone");
        } catch (IOException expected) {
            Check.isTrue(expected.getMessage().contains("compacted"), "says why: " + expected.getMessage());
        }
    }

    /**
     * The other half: data/sm still there, data/raft gone. The node used to start on a fresh log at term 0 with no
     * vote, so it could vote twice in one term and had forgotten every entry it acknowledged after its last flush.
     */
    @Test
    public void refusesLsmTablesWhoseRaftLogIsGone() throws Exception {
        Map<String, NodeAddress> cluster = Map.of("n1", new NodeAddress("127.0.0.1", freePort(), freePort()));
        Path dir = Files.createTempDirectory("raftkv-raftgone").toRealPath();
        RaftConfig compactOften = new RaftConfig(150, 300, 50, 512, 5);
        try (KvServer s = new KvServer("n1", cluster, dir, compactOften, "lsm")) {
            s.start();
            Check.eventually(() -> s.node().status().role() == RaftNode.Role.LEADER, 5000, "leader elected");
            int port = cluster.get("n1").httpPort();
            for (int i = 0; i < 12; i++) Check.equal(200, call("PUT", port, "/kv/k" + i, "v" + i).statusCode(), "put k" + i);
            Check.eventually(() -> s.node().status().snapshotIndex() > 0, 5000, "lsm flushed and log compacted");
        }
        try (var files = Files.walk(dir.resolve("raft"))) {
            for (Path p : (Iterable<Path>) files.sorted(java.util.Comparator.reverseOrder())::iterator) Files.delete(p);
        }
        long before = openFilesUnder(dir);
        try {
            new KvServer("n1", cluster, dir, compactOften, "lsm").close();
            throw new AssertionError("started with LSM tables but no Raft log, term or vote");
        } catch (IOException expected) {
            Check.isTrue(expected.getMessage().contains("no term or vote"), "says why: " + expected.getMessage());
        }
        if (before >= 0) Check.equal(before, openFilesUnder(dir), "files left open by the refused start");
        Check.isTrue(Files.exists(dir.resolve("sm")), "the tables are kept, so data/raft can still be restored");
    }

    @Test
    public void refusesUnknownOrIncompleteOptions() {
        Map<String, String> ok = KvServer.parseOptions(new String[] {"--id", "n1", "--cluster", "n1=a:1:2", "--data", "d"});
        Check.equal("d", ok.get("--data"), "data dir");
        Check.equal("memory", KvServer.parseOptions(new String[] {"--id", "n1", "--cluster", "n1=a:1:2",
                "--engine", "memory"}).get("--engine"), "memory engine");
        for (String[] bad : new String[][] {
                {"--id", "n1", "--cluster", "n1=a:1:2", "--date", "/mnt/n1"}, // a typo used to mean the default dir
                {"--id", "n1", "--cluster", "n1=a:1:2", "--data"},
                {"--id", "n1", "--cluster", "n1=a:1:2", "--data", ""},
                {"--id", "n1", "--id", "n2", "--cluster", "n1=a:1:2"},
                {"--cluster", "n1=a:1:2"},
                {"--id", "n1", "--cluster", "n1=a:1:2", "--engine", "rocks"}, // used to create the raft log first
                {"--id", "n1", "--cluster", "n1=a:1:2", "--engine", "LSM"},
                {"n1", "--id", "--cluster", "n1=a:1:2"}}) {
            try {
                KvServer.parseOptions(bad);
                throw new AssertionError("accepted " + String.join(" ", bad));
            } catch (IllegalArgumentException expected) {
                Check.isTrue(expected.getMessage() != null && !expected.getMessage().isEmpty(), "message");
            }
        }
    }

    private final HttpClient http = HttpClient.newBuilder().followRedirects(HttpClient.Redirect.NEVER).build();

    private HttpResponse<String> call(String method, int port, String path, String body) throws Exception {
        return call(method, port, path, body, 0, 0);
    }

    private HttpResponse<String> call(String method, int port, String path, String body, long client, long seq)
            throws Exception {
        HttpRequest.Builder b = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + path));
        if (client != 0) b.header("X-Client-Id", Long.toString(client)).header("X-Request-Seq", Long.toString(seq));
        b.method(method, body == null ? HttpRequest.BodyPublishers.noBody() : HttpRequest.BodyPublishers.ofString(body));
        return http.send(b.build(), HttpResponse.BodyHandlers.ofString());
    }

    /**
     * HEAD is GET without the body (RFC 9110 section 9.3.2), which every general purpose server must support. It used
     * to fall through to the 405, so a client or load balancer checking whether a key exists was told HEAD is not
     * allowed, and the JDK server logged a warning for each one because a body length was given on a HEAD exchange.
     */
    @Test
    public void headIsAnsweredLikeGetWithoutTheBody() throws Exception {
        Map<String, NodeAddress> cluster = Map.of("n1", new NodeAddress("127.0.0.1", freePort(), freePort()));
        Path dir = Files.createTempDirectory("raftkv-head");
        try (KvServer s = new KvServer("n1", cluster, dir, RaftConfig.defaults(), "memory")) {
            s.start();
            Check.eventually(() -> s.node().status().role() == RaftNode.Role.LEADER, 5000, "leader elected");
            int port = cluster.get("n1").httpPort();
            Check.equal(200, call("PUT", port, "/kv/greeting", "hello").statusCode(), "put");

            HttpResponse<String> r = call("HEAD", port, "/kv/greeting", null);
            Check.equal(200, r.statusCode(), "HEAD of a present key");
            Check.equal("5", r.headers().firstValue("Content-Length").orElse(""), "the length GET would send");
            Check.equal("", r.body(), "no body");
            r = call("HEAD", port, "/kv/absent", null);
            Check.equal(404, r.statusCode(), "HEAD of an absent key");
            Check.equal("", r.body(), "no body on the 404 either");
            Check.equal(200, call("HEAD", port, "/status", null).statusCode(), "HEAD /status");
            Check.equal("hello", call("GET", port, "/kv/greeting", null).body(), "GET still sends the value");

            // An empty value has a length too: GET says 0, and HEAD must say the same rather than leave it out.
            Check.equal(200, call("PUT", port, "/kv/empty", "").statusCode(), "put an empty value");
            Check.equal("0", call("GET", port, "/kv/empty", null).headers().firstValue("Content-Length").orElse(""),
                    "GET of an empty value");
            r = call("HEAD", port, "/kv/empty", null);
            Check.equal(200, r.statusCode(), "HEAD of a key with an empty value");
            Check.equal("0", r.headers().firstValue("Content-Length").orElse(""), "the length GET sends for it");

            r = call("PATCH", port, "/kv/greeting", "x");
            Check.equal(405, r.statusCode(), "PATCH");
            Check.equal("GET, HEAD, PUT, DELETE", r.headers().firstValue("Allow").orElse(""), "Allow names HEAD");
        }
    }

    /**
     * A request that stops arriving halfway, in its headers or in its body, is dropped once it has taken longer than
     * {@link KvServer#MAX_REQUEST_SECONDS}. The JDK server's default is to wait for the rest forever, so each such
     * connection held a socket and a thread for as long as the client liked.
     */
    @Test
    public void aRequestThatStopsHalfwayIsDropped() throws Exception {
        Map<String, NodeAddress> cluster = Map.of("n1", new NodeAddress("127.0.0.1", freePort(), freePort()));
        Path dir = Files.createTempDirectory("raftkv-halfway");
        try (KvServer s = new KvServer("n1", cluster, dir, RaftConfig.defaults(), "memory")) {
            s.start();
            Check.eventually(() -> s.node().status().role() == RaftNode.Role.LEADER, 5000, "leader elected");
            int port = cluster.get("n1").httpPort();
            String[] halves = {"GET /kv/x HTTP/1.1\r\nHost: 127.0.0.1\r\n",
                    "PUT /kv/x HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Length: 100\r\n\r\nab"};
            java.util.List<java.net.Socket> open = new java.util.ArrayList<>();
            try {
                for (String half : halves) {
                    java.net.Socket c = new java.net.Socket("127.0.0.1", port);
                    open.add(c);
                    c.getOutputStream().write(half.getBytes(java.nio.charset.StandardCharsets.ISO_8859_1));
                }
                long deadline = System.currentTimeMillis() + (KvServer.MAX_REQUEST_SECONDS + 5) * 1000L;
                for (int i = 0; i < halves.length; i++) {
                    java.net.Socket c = open.get(i);
                    c.setSoTimeout((int) Math.max(1, deadline - System.currentTimeMillis()));
                    try {
                        Check.equal(-1, c.getInputStream().read(), "nothing is answered to half request " + i);
                    } catch (java.net.SocketTimeoutException e) {
                        throw new AssertionError("half request " + i + " still open after "
                                + (KvServer.MAX_REQUEST_SECONDS + 5) + " s");
                    } catch (IOException reset) {
                        // closed with a reset: dropped all the same
                    }
                }
            } finally {
                for (java.net.Socket c : open) c.close();
            }
            Check.equal(null, s.store().get("x"), "the half written value was not stored");
            Check.equal(200, call("PUT", port, "/kv/x", "whole").statusCode(), "a whole request is still served");
        }
    }

    /**
     * A node that knows no leader cannot redirect, so every request it cannot serve must be told to come back: 503
     * with Retry-After, never a 307 with no Location, a 500 or a dropped connection, which a client would take as the
     * node being broken rather than the cluster electing. Only n1 of three runs here, so no election can succeed and
     * n1 stays without a leader however long it waits; the requests go out after its first elections have failed.
     */
    @Test
    public void aNodeWithNoLeaderAnswers503WithRetryAfter() throws Exception {
        Map<String, NodeAddress> cluster = new LinkedHashMap<>();
        for (String id : new String[] {"n1", "n2", "n3"}) cluster.put(id, new NodeAddress("127.0.0.1", freePort(), freePort()));
        Path dir = Files.createTempDirectory("raftkv-noleader");
        try (KvServer s = new KvServer("n1", cluster, dir, RaftConfig.defaults(), "memory")) {
            s.start();
            Check.sleep(700); // a few election timeouts: n1 has tried and failed to find a majority
            Check.isTrue(s.node().status().leaderId() == null, "no leader known");
            int port = cluster.get("n1").httpPort();
            for (String method : new String[] {"GET", "HEAD", "PUT", "DELETE"}) {
                HttpResponse<String> r = call(method, port, "/kv/x", method.equals("PUT") ? "v" : null, 7, 1);
                Check.equal(503, r.statusCode(), method + " with no leader");
                Check.equal("1", r.headers().firstValue("Retry-After").orElse(""), method + " says when to retry");
                Check.isTrue(r.headers().firstValue("Location").isEmpty(), method + " names no leader to go to");
            }
            Check.equal(0, s.store().size(), "nothing was written");
        }
    }

    /**
     * A leader whose followers are gone stays leader, since nothing deposes it, but can never confirm a read. The GET
     * must be answered 503 once its wait is over, not hang, and the read it queued must be given up on: KvServer
     * cancels it, and the leader drops a cancelled read. Left queued, every client retry through the outage added one
     * more read to the leader's list, each one scanned on every heartbeat reply until the followers came back.
     */
    @Test
    public void aLeaderThatLostItsFollowersTimesOutAReadAndDropsIt() throws Exception {
        Map<String, NodeAddress> cluster = new LinkedHashMap<>();
        for (String id : new String[] {"n1", "n2", "n3"}) cluster.put(id, new NodeAddress("127.0.0.1", freePort(), freePort()));
        Path base = Files.createTempDirectory("raftkv-lostquorum");
        Map<String, KvServer> servers = new HashMap<>();
        try {
            for (String id : cluster.keySet()) {
                KvServer s = new KvServer(id, cluster, base.resolve(id), RaftConfig.defaults(), "memory");
                servers.put(id, s);
                s.start();
            }
            Check.eventually(() -> servers.values().stream()
                    .anyMatch(s -> s.node().status().role() == RaftNode.Role.LEADER), 5000, "leader elected");
            KvServer leader = servers.values().stream().filter(s -> s.node().status().role() == RaftNode.Role.LEADER)
                    .findFirst().orElseThrow();
            int port = cluster.get(leader.node().id()).httpPort();
            Check.equal(200, call("PUT", port, "/kv/k", "v").statusCode(), "write with the followers up");
            for (KvServer s : servers.values()) if (s != leader) s.close();

            long start = System.nanoTime();
            HttpResponse<String> r = call("GET", port, "/kv/k", null);
            long tookMs = (System.nanoTime() - start) / 1_000_000;
            Check.equal(503, r.statusCode(), "read on a leader that cannot reach a majority: " + r.body());
            Check.isTrue(r.body().contains("timed out"), "says it timed out: " + r.body());
            Check.isTrue(tookMs >= 2500 && tookMs < 6000, "answered when its wait was over, after " + tookMs + " ms");
            Check.equal(RaftNode.Role.LEADER, leader.node().status().role(), "still leader, with nobody to depose it");

            // The node runs tasks in order: once a write proposed after a new read is in its log, that read has been
            // queued, and the queue has been swept of reads whose callers gave up.
            var live = leader.node().readBarrier();
            long logged = leader.node().status().lastLogIndex();
            leader.node().propose(raftkv.kv.KvStateMachine.put(0, 0, "never", "committed".getBytes()));
            Check.eventually(() -> leader.node().status().lastLogIndex() > logged, 1000, "write after the read appended");
            Check.equal(1, leader.node().status().pendingReads(), "only the live read is queued, not the one answered 503");
            live.cancel(false);
        } finally {
            servers.values().forEach(KvServer::close);
        }
    }

    /**
     * A node whose storage fails stops itself (fail stop), but its HTTP port stays open. It used to go on answering
     * /status 200 with the role it last had, LEADER here, next to the real leader, and every request 503 "no leader
     * elected yet" with Retry-After: 1, so a client pointed at it retried forever. Here the raft directory goes away
     * under a running leader: the open log still takes appends, but the first compaction cannot write its snapshot.
     */
    @Test
    public void aNodeStoppedByAStorageFailureSaysSoInsteadOfAskingForRetries() throws Exception {
        Map<String, NodeAddress> cluster = Map.of("n1", new NodeAddress("127.0.0.1", freePort(), freePort()));
        Path dir = Files.createTempDirectory("raftkv-failstop").toRealPath();
        RaftConfig compactOften = new RaftConfig(150, 300, 50, 512, 5);
        try (KvServer s = new KvServer("n1", cluster, dir, compactOften, "memory")) {
            s.start();
            Check.eventually(() -> s.node().status().role() == RaftNode.Role.LEADER, 5000, "leader elected");
            int port = cluster.get("n1").httpPort();
            try (var files = Files.walk(dir.resolve("raft"))) {
                for (Path p : (Iterable<Path>) files.sorted(java.util.Comparator.reverseOrder())::iterator) Files.delete(p);
            }
            for (int i = 0; i < 20 && s.node().isRunning(); i++) call("PUT", port, "/kv/k" + i, "v");
            Check.isTrue(!s.node().isRunning(), "the node stopped itself on the failed snapshot write");
            for (String method : new String[] {"GET", "HEAD", "PUT", "DELETE"}) {
                HttpResponse<String> r = call(method, port, "/kv/x", method.equals("PUT") ? "v" : null);
                Check.equal(503, r.statusCode(), method + " on a stopped node");
                Check.isTrue(r.headers().firstValue("Retry-After").isEmpty(), method + " does not ask to retry here");
                if (!method.equals("HEAD")) Check.isTrue(r.body().contains("storage failure"), method + ": " + r.body());
            }
            HttpResponse<String> r = call("GET", port, "/status", null);
            Check.equal(503, r.statusCode(), "/status of a stopped node");
            Check.isTrue(r.body().contains("storage failure") && !r.body().contains("LEADER"), "/status: " + r.body());
        }
    }

    /**
     * A stored value went out with no Content-Type, so a browser opening the key sniffed "<script>" in it as HTML and
     * ran it on the node's origin. Values are now bytes, messages plain text, and nosniff tells browsers to keep it so.
     */
    @Test
    public void aValueIsNeverServedAsSomethingABrowserWouldRender() throws Exception {
        Map<String, NodeAddress> cluster = Map.of("n1", new NodeAddress("127.0.0.1", freePort(), freePort()));
        Path dir = Files.createTempDirectory("raftkv-types");
        try (KvServer s = new KvServer("n1", cluster, dir, RaftConfig.defaults(), "memory")) {
            s.start();
            Check.eventually(() -> s.node().status().role() == RaftNode.Role.LEADER, 5000, "leader elected");
            int port = cluster.get("n1").httpPort();
            String page = "<html><script>alert(document.cookie)</script></html>";
            HttpResponse<String> r = call("PUT", port, "/kv/page", page);
            Check.equal(200, r.statusCode(), "put");
            Check.equal("text/plain; charset=utf-8", r.headers().firstValue("Content-Type").orElse(""), "PUT reply type");
            for (String method : new String[] {"GET", "HEAD"}) {
                r = call(method, port, "/kv/page", null);
                Check.equal(200, r.statusCode(), method);
                Check.equal("application/octet-stream", r.headers().firstValue("Content-Type").orElse(""), method + " type");
                Check.equal("nosniff", r.headers().firstValue("X-Content-Type-Options").orElse(""), method + " nosniff");
            }
            Check.equal(page, call("GET", port, "/kv/page", null).body(), "the value comes back unchanged");
            r = call("GET", port, "/kv/absent", null);
            Check.equal("text/plain; charset=utf-8", r.headers().firstValue("Content-Type").orElse(""), "404 type");
            Check.equal("nosniff", r.headers().firstValue("X-Content-Type-Options").orElse(""), "404 nosniff");
            r = call("GET", port, "/status", null);
            Check.equal("application/json", r.headers().firstValue("Content-Type").orElse(""), "status keeps its JSON type");
        }
    }

    /**
     * /status was formatted in the JVM's default locale, which comes from LANG, and under ar_EG or fa_IR %d writes
     * Arabic or Persian digits: the node answered "term": followed by U+0663 for term 3, which is not JSON, so any
     * monitor parsing /status failed on every node started under such a LANG.
     */
    @Test
    public void statusIsJsonWhateverTheLocale() throws Exception {
        Map<String, NodeAddress> cluster = Map.of("n1", new NodeAddress("127.0.0.1", freePort(), freePort()));
        Path dir = Files.createTempDirectory("raftkv-locale");
        java.util.Locale before = java.util.Locale.getDefault();
        try (KvServer s = new KvServer("n1", cluster, dir, RaftConfig.defaults(), "memory")) {
            s.start();
            Check.eventually(() -> s.node().status().role() == RaftNode.Role.LEADER, 5000, "leader elected");
            int port = cluster.get("n1").httpPort();
            for (String key : new String[] {"a", "b", "c"})
                Check.equal(200, call("PUT", port, "/kv/" + key, "v").statusCode(), "put " + key);
            for (String tag : new String[] {"ar-EG", "fa-IR", "th-TH-u-nu-thai"}) {
                java.util.Locale.setDefault(java.util.Locale.forLanguageTag(tag));
                String body = call("GET", port, "/status", null).body();
                Check.isTrue(body.matches("\\{\"id\":\"n1\",\"role\":\"LEADER\",\"term\":[0-9]+,\"leader\":\"n1\","
                        + "\"commitIndex\":[0-9]+,\"lastApplied\":[0-9]+,\"lastLogIndex\":[0-9]+,\"snapshotIndex\":0,"
                        + "\"keys\":3}\\R"), "status under " + tag + ": " + body);
            }
        } finally {
            java.util.Locale.setDefault(before);
        }
    }

    /**
     * curl and browsers resolve "." and ".." segments before sending, other clients do not, so a key holding one named
     * a different key depending on who asked: "PUT /kv/a/../b" stored "a/../b", which curl could only ever reach as
     * "b". Such keys are refused, encoded dots included; dots inside a segment are ordinary characters.
     */
    @Test
    public void aKeyWithADotSegmentIsRefused() throws Exception {
        Map<String, NodeAddress> cluster = Map.of("n1", new NodeAddress("127.0.0.1", freePort(), freePort()));
        Path dir = Files.createTempDirectory("raftkv-dots");
        try (KvServer s = new KvServer("n1", cluster, dir, RaftConfig.defaults(), "memory")) {
            s.start();
            Check.eventually(() -> s.node().status().role() == RaftNode.Role.LEADER, 5000, "leader elected");
            int port = cluster.get("n1").httpPort();
            for (String path : new String[] {"/kv/a/../b", "/kv/./a", "/kv/..", "/kv/a/.", "/kv/%2E%2E/b", "/kv/a/%2e"}) {
                for (String method : new String[] {"PUT", "GET", "DELETE"}) {
                    String head = rawRequest(port, method + " " + path + " HTTP/1.1\r\nHost: x\r\nContent-Length: 1\r\n"
                            + "Connection: close\r\n\r\nv");
                    Check.isTrue(head.startsWith("HTTP/1.1 400"), method + " " + path + ": " + head);
                }
            }
            Check.equal(0, s.store().size(), "nothing was written");
            for (String key : new String[] {"a..b", ".hidden", "...", "a./.b"}) {
                Check.equal(200, call("PUT", port, "/kv/" + key, "v").statusCode(), "put " + key);
                Check.equal("v", call("GET", port, "/kv/" + key, null).body(), "get " + key);
            }
        }
    }

    /** A read that throws (here, a corrupt LSM block) used to close the connection without a response. */
    @Test
    public void aFailedReadIsAnswered500NotADroppedConnection() throws Exception {
        Map<String, NodeAddress> cluster = Map.of("n1", new NodeAddress("127.0.0.1", freePort(), freePort()));
        Path dir = Files.createTempDirectory("raftkv-500");
        try (KvServer s = new KvServer("n1", cluster, dir, RaftConfig.defaults(), "lsm")) {
            s.start();
            Check.eventually(() -> s.node().status().role() == RaftNode.Role.LEADER, 5000, "leader elected");
            int port = cluster.get("n1").httpPort();
            String big = "v".repeat(KvServer.MAX_VALUE_BYTES - 1000);
            for (int i = 0; i < 5; i++) Check.equal(200, call("PUT", port, "/kv/k" + i, big).statusCode(), "put k" + i);
            Path table;
            try (var files = Files.list(dir.resolve("sm"))) { // five values over the 4 MiB memtable: flushed
                table = files.filter(p -> p.getFileName().toString().startsWith("sst-")).findFirst().orElseThrow();
            }
            try (java.io.RandomAccessFile f = new java.io.RandomAccessFile(table.toFile(), "rw")) {
                f.seek(10); // inside the first data block, which holds k0
                int b = f.read();
                f.seek(10);
                f.write(b ^ 0x20);
            }
            HttpResponse<String> r = call("GET", port, "/kv/k0", null);
            Check.equal(500, r.statusCode(), "a corrupt block is a server error");
            Check.isTrue(r.body().contains("corrupt"), "the body says why: " + r.body());
        }
        // Started again on the damaged table, the node is refused while counting its keys, and must not keep the LSM
        // tables open: only the Raft log and the lock used to be closed, so each failed start leaked every table.
        long before = openFilesUnder(dir.toRealPath());
        try {
            new KvServer("n1", cluster, dir, RaftConfig.defaults(), "lsm").close();
            throw new AssertionError("started on a corrupt LSM table");
        } catch (IOException | java.io.UncheckedIOException expected) {
            Check.isTrue(expected.getMessage().contains("corrupt"), "says why: " + expected.getMessage());
        }
        if (before >= 0) Check.equal(before, openFilesUnder(dir.toRealPath()), "files left open by the refused start");
    }

    /**
     * A length prefix claiming 64 MiB used to allocate 64 MiB before a byte of the frame arrived, so a few connections
     * that sent only prefixes could exhaust the heap. The reader may only be handed buffers it can fill from what
     * has actually arrived, and frames still come through whole, large or small, and a short one is refused.
     */
    @Test
    public void aFrameLengthPrefixDoesNotAllocateBeforeTheBytesArrive() throws Exception {
        int[] largestBuffer = {0};
        java.util.function.Function<byte[], java.io.DataInputStream> stream = bytes ->
                new java.io.DataInputStream(new java.io.ByteArrayInputStream(bytes) {
                    @Override
                    public synchronized int read(byte[] b, int off, int len) {
                        largestBuffer[0] = Math.max(largestBuffer[0], b.length);
                        return super.read(b, off, len);
                    }
                });
        java.nio.ByteBuffer claim = java.nio.ByteBuffer.allocate(4 + 100).putInt(TcpTransport.MAX_FRAME);
        try {
            TcpTransport.readFrame(stream.apply(claim.array()));
            throw new AssertionError("a frame cut short was accepted");
        } catch (java.io.EOFException expected) {
            // refused
        }
        Check.isTrue(largestBuffer[0] <= 1 << 20, "a 64 MiB claim with 100 bytes behind it was given a "
                + largestBuffer[0] + " byte buffer");

        for (int len : new int[] {1, 1000, 1 << 20, (1 << 20) + 1, 3 << 20}) {
            byte[] body = new byte[len];
            new java.util.Random(len).nextBytes(body);
            byte[] wire = java.nio.ByteBuffer.allocate(4 + len).putInt(len).put(body).array();
            Check.isTrue(Arrays.equals(body, TcpTransport.readFrame(stream.apply(wire))), "a " + len + " byte frame");
        }
        for (int bad : new int[] {0, -1, TcpTransport.MAX_FRAME + 1}) {
            try {
                TcpTransport.readFrame(stream.apply(java.nio.ByteBuffer.allocate(4).putInt(bad).array()));
                throw new AssertionError("frame length " + bad + " was accepted");
            } catch (java.io.IOException expected) {
                // refused
            }
        }
    }

    /**
     * A transport that cannot bind its Raft port (another program has it) closes the socket it had opened for it.
     * It used to stay open until a garbage collection, so a node retried on a taken port used up descriptors.
     */
    @Test
    public void aTransportThatCannotBindLeavesNoSocketOpen() throws Exception {
        Path fds = Path.of("/proc/self/fd");
        if (!Files.isDirectory(fds)) return;
        try (ServerSocket taken = new ServerSocket(0, 50, java.net.InetAddress.getLoopbackAddress())) {
            java.net.InetSocketAddress bind = new java.net.InetSocketAddress("127.0.0.1", taken.getLocalPort());
            long before;
            try (var list = Files.list(fds)) {
                before = list.count();
            }
            for (int i = 0; i < 50; i++) {
                try {
                    new TcpTransport("a", bind, Map.of(), m -> {}).close();
                    throw new AssertionError("bound a port that is taken");
                } catch (java.net.BindException expected) {
                    // refused
                }
            }
            long after;
            try (var list = Files.list(fds)) {
                after = list.count();
            }
            Check.isTrue(after - before < 10, "50 failed binds left " + (after - before) + " descriptors open");
        }
    }

    @Test
    public void anOversizedMessageIsNeverPutOnTheWire() throws Exception {
        // b is a bare socket, so the test sees exactly which frames a writes. A frame over the cap would make a
        // real peer close the connection, and a would throw away every message queued behind it.
        try (ServerSocket b = new ServerSocket(0)) {
            Map<String, java.net.InetSocketAddress> addrs = Map.of(
                    "a", new java.net.InetSocketAddress("127.0.0.1", freePort()),
                    "b", new java.net.InetSocketAddress("127.0.0.1", b.getLocalPort()));
            try (TcpTransport a = new TcpTransport("a", addrs.get("a"), addrs, m -> {})) {
                a.send("b", new raftkv.core.Message.InstallSnapshot(1, "a", 5, 1, new byte[TcpTransport.MAX_FRAME], 1));
                a.send("b", new raftkv.core.Message.RequestVote(2, "a", 0, 0, false));
                b.setSoTimeout(5000);
                try (java.net.Socket s = b.accept();
                     java.io.DataInputStream in = new java.io.DataInputStream(s.getInputStream())) {
                    s.setSoTimeout(5000);
                    int len = in.readInt();
                    Check.isTrue(len > 0 && len <= TcpTransport.MAX_FRAME, "first frame is " + len + " bytes");
                    byte[] frame = new byte[len];
                    in.readFully(frame);
                    raftkv.core.Message m = raftkv.transport.Codec.decode(frame);
                    Check.isTrue(m instanceof raftkv.core.Message.RequestVote v && v.term() == 2, "got " + m);
                }
            }
        }
    }

    /**
     * A connection whose peer vanished without a FIN (power cut, partition) is never closed by reading from it, so
     * each such reconnect used to leave one more socket and thread behind. A peer's new connection now replaces its
     * old one, while messages on both still get through.
     */
    @Test
    public void aPeersNewConnectionClosesItsOldOne() throws Exception {
        Map<String, java.net.InetSocketAddress> addrs = Map.of(
                "a", new java.net.InetSocketAddress("127.0.0.1", freePort()),
                "b", new java.net.InetSocketAddress("127.0.0.1", freePort()));
        java.util.concurrent.BlockingQueue<raftkv.core.Message> got = new java.util.concurrent.LinkedBlockingQueue<>();
        TcpTransport a = new TcpTransport("a", addrs.get("a"), addrs, got::add);
        try (java.net.Socket old = new java.net.Socket("127.0.0.1", addrs.get("a").getPort());
             java.net.Socket fresh = new java.net.Socket("127.0.0.1", addrs.get("a").getPort())) {
            writeFrame(old, new raftkv.core.Message.RequestVote(1, "b", 0, 0, true));
            Check.isTrue(got.poll(5, java.util.concurrent.TimeUnit.SECONDS) != null, "message on the old connection");
            writeFrame(fresh, new raftkv.core.Message.RequestVote(2, "b", 0, 0, true));
            Check.isTrue(got.poll(5, java.util.concurrent.TimeUnit.SECONDS) != null, "message on the new connection");
            old.setSoTimeout(5000);
            try {
                Check.equal(-1, old.getInputStream().read(), "old connection closed by a");
            } catch (java.net.SocketTimeoutException e) {
                throw new AssertionError("b's old connection is still open after it reconnected");
            } catch (java.net.SocketException reset) {
                // closed by a: fine
            }
            writeFrame(fresh, new raftkv.core.Message.RequestVote(3, "b", 0, 0, true));
            Check.isTrue(got.poll(5, java.util.concurrent.TimeUnit.SECONDS) != null, "new connection still served");
        } finally {
            a.close();
        }
    }

    /**
     * A connection that never delivers a peer's message, here one that sends nothing and one that sends half a
     * frame's length prefix, used to be read from forever: anyone who could reach the Raft port could hold a socket
     * and a thread per connection until the node ran out of file descriptors. They are now closed once they stay
     * silent for {@link TcpTransport#FIRST_MESSAGE_TIMEOUT_MS}, while a peer's connection may idle for longer.
     */
    @Test
    public void aConnectionThatNeverSendsAPeersMessageIsClosed() throws Exception {
        Map<String, java.net.InetSocketAddress> addrs = Map.of(
                "a", new java.net.InetSocketAddress("127.0.0.1", freePort()),
                "b", new java.net.InetSocketAddress("127.0.0.1", freePort()));
        java.util.concurrent.BlockingQueue<raftkv.core.Message> got = new java.util.concurrent.LinkedBlockingQueue<>();
        TcpTransport a = new TcpTransport("a", addrs.get("a"), addrs, got::add);
        int port = addrs.get("a").getPort();
        try (java.net.Socket silent = new java.net.Socket("127.0.0.1", port);
             java.net.Socket partial = new java.net.Socket("127.0.0.1", port);
             java.net.Socket peer = new java.net.Socket("127.0.0.1", port)) {
            partial.getOutputStream().write(new byte[] {0, 0});
            writeFrame(peer, new raftkv.core.Message.RequestVote(1, "b", 0, 0, true));
            Check.isTrue(got.poll(5, java.util.concurrent.TimeUnit.SECONDS) != null, "the peer's message");
            for (java.net.Socket s : new java.net.Socket[] {silent, partial}) {
                s.setSoTimeout(TcpTransport.FIRST_MESSAGE_TIMEOUT_MS + 5000);
                try {
                    Check.equal(-1, s.getInputStream().read(), "connection closed by a");
                } catch (java.net.SocketTimeoutException e) {
                    throw new AssertionError("a connection that never sent a message is still open");
                } catch (java.net.SocketException reset) {
                    // closed by a: fine
                }
            }
            Check.sleep(1000); // the peer has now been quiet for longer than the timeout
            writeFrame(peer, new raftkv.core.Message.RequestVote(2, "b", 0, 0, true));
            Check.isTrue(got.poll(5, java.util.concurrent.TimeUnit.SECONDS) != null,
                    "the peer's connection still served after idling past the timeout");
        } finally {
            a.close();
        }
    }

    /**
     * A connection whose first message names a node that is not a peer (another cluster's node, this node's own id,
     * or anyone else) is closed at once and its message dropped. It used to be kept open for as long as it sent a
     * message every few seconds, so such senders could hold a socket and thread each without limit.
     */
    @Test
    public void aConnectionWhoseFirstMessageIsNotFromAPeerIsClosed() throws Exception {
        Map<String, java.net.InetSocketAddress> addrs = Map.of(
                "a", new java.net.InetSocketAddress("127.0.0.1", freePort()),
                "b", new java.net.InetSocketAddress("127.0.0.1", freePort()));
        java.util.concurrent.BlockingQueue<raftkv.core.Message> got = new java.util.concurrent.LinkedBlockingQueue<>();
        TcpTransport a = new TcpTransport("a", addrs.get("a"), addrs, got::add);
        int port = addrs.get("a").getPort();
        try (java.net.Socket stranger = new java.net.Socket("127.0.0.1", port);
             java.net.Socket self = new java.net.Socket("127.0.0.1", port);
             java.net.Socket peer = new java.net.Socket("127.0.0.1", port)) {
            writeFrame(stranger, new raftkv.core.Message.RequestVote(1, "z", 0, 0, true));
            writeFrame(self, new raftkv.core.Message.RequestVote(1, "a", 0, 0, true));
            for (java.net.Socket s : new java.net.Socket[] {stranger, self}) {
                s.setSoTimeout(TcpTransport.FIRST_MESSAGE_TIMEOUT_MS / 2); // well before the silence timeout
                try {
                    Check.equal(-1, s.getInputStream().read(), "connection closed by a");
                } catch (java.net.SocketTimeoutException e) {
                    throw new AssertionError("a connection whose first message is not from a peer is still open");
                } catch (java.net.SocketException reset) {
                    // closed by a: fine
                }
            }
            Check.isTrue(got.isEmpty(), "messages from outside the cluster delivered: " + got);
            writeFrame(peer, new raftkv.core.Message.RequestVote(2, "b", 0, 0, true));
            raftkv.core.Message m = got.poll(5, java.util.concurrent.TimeUnit.SECONDS);
            Check.isTrue(m != null && m.from().equals("b"), "the peer's message still delivered: " + m);
        } finally {
            a.close();
        }
    }

    /**
     * A connection belongs to the peer its first message names. One that then wrote as another peer used to have
     * those messages delivered too, outside the one connection per peer bookkeeping, so it is closed undelivered.
     */
    @Test
    public void aConnectionThatSwitchesSenderIsClosed() throws Exception {
        Map<String, java.net.InetSocketAddress> addrs = Map.of(
                "a", new java.net.InetSocketAddress("127.0.0.1", freePort()),
                "b", new java.net.InetSocketAddress("127.0.0.1", freePort()),
                "c", new java.net.InetSocketAddress("127.0.0.1", freePort()));
        java.util.concurrent.BlockingQueue<raftkv.core.Message> got = new java.util.concurrent.LinkedBlockingQueue<>();
        TcpTransport a = new TcpTransport("a", addrs.get("a"), addrs, got::add);
        try (java.net.Socket s = new java.net.Socket("127.0.0.1", addrs.get("a").getPort())) {
            writeFrame(s, new raftkv.core.Message.RequestVote(1, "b", 0, 0, true));
            raftkv.core.Message first = got.poll(5, java.util.concurrent.TimeUnit.SECONDS);
            Check.isTrue(first != null && first.from().equals("b"), "b's message delivered: " + first);
            writeFrame(s, new raftkv.core.Message.RequestVote(2, "c", 0, 0, true));
            s.setSoTimeout(TcpTransport.FIRST_MESSAGE_TIMEOUT_MS / 2);
            try {
                Check.equal(-1, s.getInputStream().read(), "connection closed by a");
            } catch (java.net.SocketTimeoutException e) {
                throw new AssertionError("a connection that switched from b to c is still open");
            } catch (java.net.SocketException reset) {
                // closed by a: fine
            }
            Check.isTrue(got.isEmpty(), "a message naming c delivered over b's connection: " + got);
        } finally {
            a.close();
        }
    }

    private static void writeFrame(java.net.Socket s, raftkv.core.Message m) throws IOException {
        byte[] frame = raftkv.transport.Codec.encode(m);
        java.io.DataOutputStream out = new java.io.DataOutputStream(s.getOutputStream());
        out.writeInt(frame.length);
        out.write(frame);
        out.flush();
    }

    @Test
    public void theLargestCommandFitsInOneFrame() {
        // A command the transport cannot carry used to be accepted, and then dropped on every send: no follower
        // ever got it and nothing after it could commit. propose now refuses it, so the largest it takes must
        // still fit in a frame, wrapped in an AppendEntries from a node with a long id.
        byte[] frame = raftkv.transport.Codec.encode(new raftkv.core.Message.AppendEntries(Long.MAX_VALUE,
                "n".repeat(4096), Long.MAX_VALUE, Long.MAX_VALUE,
                java.util.List.of(new raftkv.core.LogEntry(Long.MAX_VALUE, new byte[RaftNode.MAX_COMMAND_BYTES])),
                Long.MAX_VALUE, Long.MAX_VALUE));
        Check.isTrue(frame.length <= TcpTransport.MAX_FRAME, "the largest command needs a " + frame.length + " byte frame");
    }

    @Test
    public void aPeerThatStopsReadingCannotPinUnboundedMemory() throws Exception {
        // b accepts the connection in the kernel but never reads, so once the socket buffers fill a's sender blocks
        // and everything after waits in a's queue. The queue was bounded only by count: 10,000 frames of up to
        // 4 MiB of commands each.
        try (ServerSocket b = new ServerSocket(0)) {
            Map<String, java.net.InetSocketAddress> addrs = Map.of(
                    "a", new java.net.InetSocketAddress("127.0.0.1", freePort()),
                    "b", new java.net.InetSocketAddress("127.0.0.1", b.getLocalPort()));
            try (TcpTransport a = new TcpTransport("a", addrs.get("a"), addrs, m -> {})) {
                byte[] command = new byte[1 << 20];
                long sent = 0;
                for (int i = 0; i < 200; i++) {
                    var e = new raftkv.core.Message.AppendEntries(1, "a", i, 1,
                            java.util.List.of(new raftkv.core.LogEntry(1, command)), 0, i);
                    a.send("b", e);
                    sent += command.length;
                }
                long queued = a.queuedBytes("b");
                Check.isTrue(queued > 0, "frames are waiting for b");
                Check.isTrue(queued <= TcpTransport.MAX_QUEUED_BYTES,
                        queued + " bytes queued for b, over the " + TcpTransport.MAX_QUEUED_BYTES + " byte cap");
                Check.isTrue(sent > TcpTransport.MAX_QUEUED_BYTES, "the test offered more than the cap");
            }
        }
    }

    @Test
    public void httpApiWithRedirectsFailoverAndRestart() throws Exception {
        Map<String, NodeAddress> cluster = new LinkedHashMap<>();
        for (int i = 1; i <= 3; i++) cluster.put("n" + i, new NodeAddress("127.0.0.1", freePort(), freePort()));
        Path base = Files.createTempDirectory("raftkv-tcp");
        Map<String, KvServer> servers = new HashMap<>();
        for (String id : cluster.keySet()) {
            KvServer s = new KvServer(id, cluster, base.resolve(id), RaftConfig.defaults());
            servers.put(id, s);
            s.start();
        }
        try {
            Check.eventually(() -> servers.values().stream()
                    .anyMatch(s -> s.node().status().role() == RaftNode.Role.LEADER), 5000, "leader elected");
            Check.sleep(400); // let followers learn who the leader is
            String leader = servers.values().stream().filter(s -> s.node().status().role() == RaftNode.Role.LEADER)
                    .findFirst().orElseThrow().node().id();
            String follower = cluster.keySet().stream().filter(id -> !id.equals(leader)).findFirst().orElseThrow();
            int leaderPort = cluster.get(leader).httpPort(), followerPort = cluster.get(follower).httpPort();

            // A follower redirects clients to the leader.
            HttpResponse<String> r = call("PUT", followerPort, "/kv/greeting", "hello");
            Check.equal(307, r.statusCode(), "follower redirects");
            Check.isTrue(r.headers().firstValue("Location").orElse("").contains(":" + leaderPort + "/kv/greeting"),
                    "Location points at the leader");
            // An absolute form request target ("GET http://host/kv/x", RFC 9112 section 3.2.2, which a client sends
            // through a proxy) must not be pasted in whole after the leader's address. The query goes along.
            String head = rawRequest(followerPort, "GET http://127.0.0.1:" + followerPort + "/kv/greeting?x=1 HTTP/1.1\r\n"
                    + "Host: 127.0.0.1:" + followerPort + "\r\nConnection: close\r\n\r\n");
            Check.isTrue(head.startsWith("HTTP/1.1 307"), "absolute form redirects: " + head);
            Check.isTrue(head.contains("\r\nLocation: http://127.0.0.1:" + leaderPort + "/kv/greeting?x=1\r\n"),
                    "absolute form Location is the leader's address and the path: " + head);

            Check.equal(200, call("PUT", leaderPort, "/kv/greeting", "hello").statusCode(), "write via leader");
            r = call("GET", leaderPort, "/kv/greeting", null);
            Check.equal(200, r.statusCode(), "linearizable read");
            Check.equal("hello", r.body(), "read value");
            Check.equal(404, call("GET", leaderPort, "/kv/missing", null).statusCode(), "missing key");

            // DELETE says whether the key was there, also when its value is empty.
            Check.equal(200, call("PUT", leaderPort, "/kv/empty", "").statusCode(), "put an empty value");
            Check.equal(200, call("DELETE", leaderPort, "/kv/empty", null).statusCode(), "delete an empty value");
            Check.equal(404, call("DELETE", leaderPort, "/kv/empty", null).statusCode(), "delete it again");

            // Exactly once writes: a retry of the latest write is fine, an older write is refused, not acked.
            Check.equal(200, call("PUT", leaderPort, "/kv/seq", "five", 77, 5).statusCode(), "seq 5");
            Check.equal(200, call("PUT", leaderPort, "/kv/seq", "five", 77, 5).statusCode(), "retry of seq 5");
            Check.equal(409, call("PUT", leaderPort, "/kv/seq", "four", 77, 4).statusCode(), "older seq 4");
            Check.equal(409, call("DELETE", leaderPort, "/kv/seq", null, 77, 3).statusCode(), "older delete");
            Check.equal("five", call("GET", leaderPort, "/kv/seq", null).body(), "stale writes changed nothing");
            // A client id with no sequence number would make every write after the first a "retry" of it, skipped
            // but answered 200. It is refused instead, and so is a sequence number that is not positive.
            HttpRequest noSeq = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + leaderPort + "/kv/noseq"))
                    .header("X-Client-Id", "88").PUT(HttpRequest.BodyPublishers.ofString("a")).build();
            Check.equal(400, http.send(noSeq, HttpResponse.BodyHandlers.ofString()).statusCode(), "client id, no seq");
            Check.equal(400, call("PUT", leaderPort, "/kv/noseq", "b", 88, 0).statusCode(), "seq 0");
            Check.equal(400, call("PUT", leaderPort, "/kv/noseq", "b", 88, -1).statusCode(), "negative seq");
            // The other way round: a sequence number with no client id (or the opt out id 0) is not deduplicated, so a
            // client sending one would think its retries were safe while each was applied again.
            HttpRequest noId = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + leaderPort + "/kv/noseq"))
                    .header("X-Request-Seq", "1").PUT(HttpRequest.BodyPublishers.ofString("c")).build();
            Check.equal(400, http.send(noId, HttpResponse.BodyHandlers.ofString()).statusCode(), "seq, no client id");
            HttpRequest zeroId = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + leaderPort + "/kv/noseq"))
                    .header("X-Client-Id", "0").header("X-Request-Seq", "1")
                    .PUT(HttpRequest.BodyPublishers.ofString("c")).build();
            Check.equal(400, http.send(zeroId, HttpResponse.BodyHandlers.ofString()).statusCode(), "seq, client id 0");
            // Each may be sent once: only the first of two was read, so "X-Client-Id: 5" then "X-Client-Id: 6" was
            // deduplicated as client 5 while anything reading the last one saw client 6.
            for (String twice : new String[] {"X-Client-Id: 90\r\nX-Client-Id: 91\r\nX-Request-Seq: 1\r\n",
                    "X-Client-Id: 90, 91\r\nX-Request-Seq: 1\r\n", "X-Client-Id: 90\r\nX-Request-Seq: 1\r\nX-Request-Seq: 2\r\n"}) {
                String reply = rawRequest(leaderPort, "PUT /kv/noseq HTTP/1.1\r\nHost: 127.0.0.1\r\n" + twice
                        + "Content-Length: 1\r\nConnection: close\r\n\r\nd");
                Check.isTrue(reply.startsWith("HTTP/1.1 400"), "repeated header refused: " + reply);
            }
            Check.equal(404, call("GET", leaderPort, "/kv/noseq", null).statusCode(), "refused writes changed nothing");

            // Keys are decoded as URI paths: %20 is a space, but a plus sign stays a plus sign.
            Check.equal(200, call("PUT", leaderPort, "/kv/a+b", "plus").statusCode(), "put a+b");
            Check.equal(200, call("PUT", leaderPort, "/kv/a%20b", "space").statusCode(), "put a%20b");
            Check.equal("plus", call("GET", leaderPort, "/kv/a+b", null).body(), "a+b is its own key");
            Check.equal("space", call("GET", leaderPort, "/kv/a%20b", null).body(), "a%20b is the key 'a b'");
            Check.equal("space", new String(servers.get(leader).store().get("a b")), "decoded key in the store");
            // Escapes that are not UTF-8 are refused: decoded leniently, %FF and %FE both became U+FFFD and
            // two different keys overwrote each other.
            Check.equal(400, call("PUT", leaderPort, "/kv/%FF", "ff").statusCode(), "put %FF");
            Check.equal(400, call("PUT", leaderPort, "/kv/%FE", "fe").statusCode(), "put %FE");
            Check.equal(400, call("GET", leaderPort, "/kv/%C3", null).statusCode(), "truncated sequence");
            Check.equal(null, servers.get(leader).store().get("\uFFFD"), "nothing stored under U+FFFD");
            Check.equal(200, call("PUT", leaderPort, "/kv/caf%C3%A9", "e9").statusCode(), "put a real UTF-8 key");
            Check.equal("e9", new String(servers.get(leader).store().get("caf\u00e9")), "decoded UTF-8 key");
            // The same key sent unescaped, as curl sends it: the bytes C3 A9 must name "café", not "cafÃ©".
            String raw = rawRequest(leaderPort, "GET /kv/caf\u00c3\u00a9 HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n");
            Check.isTrue(raw.startsWith("HTTP/1.1 200"), "unescaped UTF-8 key finds the escaped one: " + raw);
            raw = rawRequest(leaderPort, "PUT /kv/na\u00c3\u00afve HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Length: 2\r\n"
                    + "Connection: close\r\n\r\nef");
            Check.isTrue(raw.startsWith("HTTP/1.1 200"), "put an unescaped UTF-8 key: " + raw);
            Check.equal("ef", new String(servers.get(leader).store().get("na\u00efve")), "unescaped key stored as UTF-8");
            Check.equal(null, servers.get(leader).store().get("na\u00c3\u00afve"), "nothing under the double encoded key");
            // A lone raw byte that is not UTF-8 (a Latin-1 client's "é") is refused like %E9.
            raw = rawRequest(leaderPort, "GET /kv/caf\u00e9 HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n");
            Check.isTrue(raw.startsWith("HTTP/1.1 400"), "raw Latin-1 byte refused: " + raw);

            // Values are capped, so one request cannot put an unbounded entry in the replicated log.
            String atCap = "x".repeat(KvServer.MAX_VALUE_BYTES);
            Check.equal(200, call("PUT", leaderPort, "/kv/big", atCap).statusCode(), "value at the cap");
            // The 413 must reach the client every time, not be lost to a reset because the body went unread.
            for (int i = 0; i < 20; i++)
                Check.equal(413, call("PUT", leaderPort, "/kv/big", atCap + "x").statusCode(), "value over the cap");
            Check.equal(atCap.length(), call("GET", leaderPort, "/kv/big", null).body().length(), "big value kept");
            // A Content-Length is read by its value: 22 digits with leading zeros is still 5 bytes, not over the cap.
            String padded = rawRequest(leaderPort, "PUT /kv/padded HTTP/1.1\r\nHost: 127.0.0.1\r\n"
                    + "Content-Length: 0000000000000000000005\r\nConnection: close\r\n\r\nhello");
            Check.isTrue(padded.startsWith("HTTP/1.1 200"), "zero padded Content-Length: " + padded);
            Check.equal("hello", call("GET", leaderPort, "/kv/padded", null).body(), "zero padded value stored");
            // Keys are capped too: the JDK server takes a path of a few hundred KB, and every key is copied into
            // the log, every replica's map and the in memory index of each LSM table that holds it.
            String longestKey = "k".repeat(KvServer.MAX_KEY_BYTES);
            Check.equal(200, call("PUT", leaderPort, "/kv/" + longestKey, "v").statusCode(), "key at the cap");
            Check.equal("v", call("GET", leaderPort, "/kv/" + longestKey, null).body(), "key at the cap kept");
            Check.equal(414, call("PUT", leaderPort, "/kv/" + longestKey + "k", "v").statusCode(), "key over the cap");
            Check.equal(414, call("GET", leaderPort, "/kv/" + longestKey + "k", null).statusCode(), "get, too long");
            // Counted in UTF-8 bytes after decoding: 512 two byte characters fit, one more does not.
            String e9 = "%C3%A9";
            Check.equal(200, call("PUT", leaderPort, "/kv/" + e9.repeat(512), "v").statusCode(), "512 x e-acute");
            Check.equal(414, call("PUT", leaderPort, "/kv/" + e9.repeat(513), "v").statusCode(), "513 x e-acute");
            Check.equal(null, servers.get(leader).store().get("k".repeat(KvServer.MAX_KEY_BYTES + 1)), "nothing stored");
            // Every refusal drains the body before answering, not only the 413: a PUT refused for its key with a 1 MiB
            // value still unread used to lose about one 414 or 400 in six to a connection reset.
            for (int i = 0; i < 20; i++) {
                Check.equal(414, call("PUT", leaderPort, "/kv/" + longestKey + "k", atCap).statusCode(),
                        "key over the cap, with a large value");
                Check.equal(400, call("PUT", leaderPort, "/kv/a/../b", atCap).statusCode(),
                        "dot segment, with a large value");
            }
            Check.isTrue(call("GET", followerPort, "/status", null).body().contains("\"role\":\"FOLLOWER\""),
                    "status endpoint");
            // Only GET /status itself: the context used to answer any method and any path that began with it.
            r = call("PUT", followerPort, "/status", "x");
            Check.equal(405, r.statusCode(), "PUT /status");
            Check.equal("GET, HEAD", r.headers().firstValue("Allow").orElse(""), "Allow on /status");
            Check.equal(405, call("DELETE", followerPort, "/status", null).statusCode(), "DELETE /status");
            Check.equal(404, call("GET", followerPort, "/statusx", null).statusCode(), "GET /statusx");
            Check.equal(404, call("GET", followerPort, "/status/n1", null).statusCode(), "GET /status/n1");

            // Kill the leader; the two survivors elect a new one and still have the data.
            servers.remove(leader).close();
            Check.eventually(() -> servers.values().stream()
                    .anyMatch(s -> s.node().status().role() == RaftNode.Role.LEADER), 5000, "new leader");
            String newLeader = servers.values().stream()
                    .filter(s -> s.node().status().role() == RaftNode.Role.LEADER).findFirst().orElseThrow().node().id();
            int newPort = cluster.get(newLeader).httpPort();
            Check.equal("hello", call("GET", newPort, "/kv/greeting", null).body(), "data survived failover");
            Check.equal(200, call("PUT", newPort, "/kv/after", "failover").statusCode(), "writes continue");

            // Restart the old leader from its data directory: it rejoins and catches up from disk plus the log.
            KvServer back = new KvServer(leader, cluster, base.resolve(leader), RaftConfig.defaults());
            servers.put(leader, back);
            back.start();
            Check.eventually(() -> back.store().get("after") != null, 5000, "restarted node caught up");
            Check.equal("hello", new String(back.store().get("greeting")), "restarted node has old data");
        } finally {
            servers.values().forEach(KvServer::close);
        }
    }
}
