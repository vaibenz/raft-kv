package raftkv;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * scripts/cluster.sh on the paths that need no JVM of a node: a copy of the script in a scratch directory, with pid
 * files pointing at stand in processes. Skipped where bash or ps is missing.
 */
public class ClusterScriptTest {
    private static boolean have(String tool) {
        for (String dir : System.getenv().getOrDefault("PATH", "").split(java.io.File.pathSeparator))
            if (Files.isExecutable(Path.of(dir, tool))) return true;
        return false;
    }

    private static int run(Path root, String... args) throws Exception {
        return run(root, null, args);
    }

    /** Runs the script with {@code bin}, if given, first on the PATH, so its programs stand in for the real ones. */
    private static int run(Path root, Path bin, String... args) throws Exception {
        return run(root, bin, java.util.Map.of(), args);
    }

    /** As above, with {@code env} added to the script's environment. */
    private static int run(Path root, Path bin, java.util.Map<String, String> env, String... args) throws Exception {
        List<String> cmd = new ArrayList<>(List.of("bash", root.resolve("scripts/cluster.sh").toString()));
        cmd.addAll(List.of(args));
        ProcessBuilder pb = new ProcessBuilder(cmd).redirectErrorStream(true).redirectOutput(ProcessBuilder.Redirect.DISCARD);
        if (bin != null) pb.environment().put("PATH", bin + java.io.File.pathSeparator + System.getenv("PATH"));
        pb.environment().putAll(env);
        Process p = pb.start();
        Check.isTrue(p.waitFor(10, TimeUnit.SECONDS), "cluster.sh " + String.join(" ", args) + " finished");
        return p.exitValue();
    }

    /**
     * A pid file outlives its node: after the node exits (or was stopped), the system may hand its pid to any other
     * process, and "kill n2" used to kill -9 that process. "restart" of a node that is still up overwrote its pid file
     * with the new process's pid, so the running node could no longer be killed or stopped through the script.
     */
    @Test
    public void killAndRestartOnlyActOnTheNodesOwnProcess() throws Exception {
        if (!have("bash") || !have("ps")) return;
        Path root = Files.createTempDirectory("raftkv-script");
        Files.createDirectories(root.resolve("scripts"));
        Files.createDirectories(root.resolve("data"));
        Files.copy(Path.of("scripts/cluster.sh"), root.resolve("scripts/cluster.sh"));
        Process bystander = new ProcessBuilder("sleep", "60").start();
        // Looks like n3's JVM to ps: "bash -c ... raftkv.jar --id n3 --cluster ..."
        Process n3 = new ProcessBuilder("bash", "-c", "sleep 60; true", "raftkv.jar", "--id", "n3", "--cluster", "x")
                .start();
        try {
            Path n2pid = root.resolve("data/n2.pid"), n3pid = root.resolve("data/n3.pid");
            Files.writeString(n2pid, bystander.pid() + "\n"); // n2 is gone, and its pid now belongs to someone else
            Check.isTrue(run(root, "kill", "n2") != 0, "kill of a node that is not running reports it");
            Files.writeString(n2pid, bystander.pid() + "\n");
            run(root, "stop");
            Check.isTrue(!bystander.waitFor(300, TimeUnit.MILLISECONDS), "an unrelated process was killed");
            Check.isTrue(!Files.exists(n2pid), "stale pid file removed");

            Files.writeString(n3pid, n3.pid() + "\n");
            Check.isTrue(run(root, "restart", "n3") != 0, "restart of a running node refused");
            Check.equal(n3.pid() + "", Files.readString(n3pid).trim(), "pid file of the running node kept");
            Check.equal(0, run(root, "kill", "n3"), "kill of the running node");
            Check.isTrue(n3.waitFor(5, TimeUnit.SECONDS), "the running node was killed");

            Check.equal(2, run(root, "kill"), "kill without a node is a usage error");
            Check.equal(2, run(root, "restart", "n9"), "restart of an unknown node is a usage error");
        } finally {
            bystander.destroyForcibly();
            n3.destroyForcibly();
            try (var files = Files.walk(root)) {
                for (Path p : (Iterable<Path>) files.sorted(java.util.Comparator.reverseOrder())::iterator) {
                    try {
                        Files.delete(p);
                    } catch (IOException ignored) {
                        // best effort
                    }
                }
            }
        }
    }
    /**
     * A node whose HTTP port is taken by another program exits during start up, but "restart" used to report it
     * started: it only checked that something answered on the port, and the other program did. The stand in java
     * fails a second after it is launched, as a node that cannot bind does, while a server that is not a node
     * answers on n2's port. Skipped where curl is missing or that port is already in use.
     */
    @Test
    public void aNodeIsOnlyReportedStartedWhenItIsTheOneAnswering() throws Exception {
        if (!have("bash") || !have("ps") || !have("curl")) return;
        com.sun.net.httpserver.HttpServer other;
        try {
            other = com.sun.net.httpserver.HttpServer.create(new java.net.InetSocketAddress("127.0.0.1", 8002), 8);
        } catch (java.net.BindException inUse) {
            return;
        }
        other.createContext("/", ex -> {
            byte[] body = "some other program\n".getBytes(java.nio.charset.StandardCharsets.UTF_8);
            ex.sendResponseHeaders(200, body.length);
            try (ex; var out = ex.getResponseBody()) {
                out.write(body);
            }
        });
        other.start();
        Path root = Files.createTempDirectory("raftkv-script");
        Files.createDirectories(root.resolve("scripts"));
        Files.createDirectories(root.resolve("data"));
        Files.createDirectories(root.resolve("bin"));
        Files.copy(Path.of("scripts/cluster.sh"), root.resolve("scripts/cluster.sh"));
        Path fakeJava = root.resolve("bin/java");
        Files.writeString(fakeJava, "#!/bin/sh\nsleep 1\necho 'java.net.BindException: Address already in use' >&2\nexit 1\n");
        Check.isTrue(fakeJava.toFile().setExecutable(true), "stand in java is executable");
        try {
            Check.equal(2, run(root, root.resolve("bin"), "restart", "n2"), "restart of a node that exits during start up");
            Check.isTrue(Files.readString(root.resolve("data/n2.log")).contains("BindException"), "the node's log kept");
            Check.isTrue(!Files.exists(root.resolve("data/n2.pid")), "no pid file for the node that exited");
        } finally {
            other.stop(0);
            try (var files = Files.walk(root)) {
                for (Path p : (Iterable<Path>) files.sorted(java.util.Comparator.reverseOrder())::iterator) {
                    try {
                        Files.delete(p);
                    } catch (IOException ignored) {
                        // best effort
                    }
                }
            }
        }
    }

    /**
     * The script asks each node's own HTTP port on 127.0.0.1, which must never go through a proxy. curl takes
     * http_proxy from the environment for 127.0.0.1 too, so on a machine with a proxy set (many company laptops and
     * CI runners) every node that started cleanly was reported as not answering after 15 s, and "status" showed the
     * proxy's error page or "down" for a healthy cluster. Here n3 answers on its port while http_proxy points at a
     * port nobody listens on. Skipped where curl is missing or n3's port is already in use.
     */
    @Test
    public void aNodeIsReachedDirectlyEvenWithAProxySet() throws Exception {
        if (!have("bash") || !have("ps") || !have("curl")) return;
        com.sun.net.httpserver.HttpServer n3;
        try {
            n3 = com.sun.net.httpserver.HttpServer.create(new java.net.InetSocketAddress("127.0.0.1", 8003), 8);
        } catch (java.net.BindException inUse) {
            return;
        }
        n3.createContext("/status", ex -> {
            byte[] body = "{\"id\":\"n3\",\"role\":\"FOLLOWER\"}\n".getBytes(java.nio.charset.StandardCharsets.UTF_8);
            ex.sendResponseHeaders(200, body.length);
            try (ex; var out = ex.getResponseBody()) {
                out.write(body);
            }
        });
        n3.start();
        Path root = Files.createTempDirectory("raftkv-script");
        Files.createDirectories(root.resolve("scripts"));
        Files.createDirectories(root.resolve("data"));
        Files.createDirectories(root.resolve("bin"));
        Files.copy(Path.of("scripts/cluster.sh"), root.resolve("scripts/cluster.sh"));
        Path fakeJava = root.resolve("bin/java"); // stays up, as a node does; its port is served by n3 above
        Files.writeString(fakeJava, "#!/bin/sh\nexec sleep 30\n");
        Check.isTrue(fakeJava.toFile().setExecutable(true), "stand in java is executable");
        java.util.Map<String, String> proxy = new java.util.HashMap<>();
        for (String name : List.of("http_proxy", "HTTP_PROXY", "all_proxy", "ALL_PROXY")) proxy.put(name, "http://127.0.0.1:9");
        proxy.put("no_proxy", "");
        proxy.put("NO_PROXY", "");
        try {
            Check.equal(0, run(root, root.resolve("bin"), proxy, "restart", "n3"), "restart of a node that answers");
        } finally {
            n3.stop(0);
            Path pid = root.resolve("data/n3.pid");
            if (Files.exists(pid)) ProcessHandle.of(Long.parseLong(Files.readString(pid).trim())).ifPresent(ProcessHandle::destroyForcibly);
            try (var files = Files.walk(root)) {
                for (Path p : (Iterable<Path>) files.sorted(java.util.Comparator.reverseOrder())::iterator) {
                    try {
                        Files.delete(p);
                    } catch (IOException ignored) {
                        // best effort
                    }
                }
            }
        }
    }

    /**
     * A node shutting down still holds its data directory lock, so "stop" returning before the JVM was gone made
     * "stop; start" fail with "data directory is in use". The stand in takes a second to exit after SIGTERM, as a node
     * closing its stores does: "stop" must not return before it has.
     */
    @Test
    public void stopWaitsForTheNodesToExit() throws Exception {
        if (!have("bash") || !have("ps")) return;
        Path root = Files.createTempDirectory("raftkv-script");
        Files.createDirectories(root.resolve("scripts"));
        Files.createDirectories(root.resolve("data"));
        Files.copy(Path.of("scripts/cluster.sh"), root.resolve("scripts/cluster.sh"));
        Process n4 = new ProcessBuilder("bash", "-c", "trap 'sleep 1; exit 0' TERM; while :; do sleep 0.1; done",
                "raftkv.jar", "--id", "n4", "--cluster", "x").start();
        try {
            Path n4pid = root.resolve("data/n4.pid");
            Files.writeString(n4pid, n4.pid() + "\n");
            Check.sleep(200); // let bash set its trap
            Check.equal(0, run(root, "stop"), "stop");
            Check.isTrue(n4.waitFor(200, TimeUnit.MILLISECONDS), "n4 had exited when stop returned");
            Check.isTrue(!Files.exists(n4pid), "pid file of the stopped node removed");
        } finally {
            n4.destroyForcibly();
            try (var files = Files.walk(root)) {
                for (Path p : (Iterable<Path>) files.sorted(java.util.Comparator.reverseOrder())::iterator) {
                    try {
                        Files.delete(p);
                    } catch (IOException ignored) {
                        // best effort
                    }
                }
            }
        }
    }
}
