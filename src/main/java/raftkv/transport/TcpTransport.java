package raftkv.transport;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import raftkv.core.Message;

/**
 * Raft messages over TCP using length prefixed frames.
 *
 * <p>Each peer gets one outbound connection and a sender thread fed by a bounded queue. The sender writes
 * every frame that is already queued before flushing, so a burst of messages costs one system call. If a
 * peer is down, frames are dropped and the connection is retried later: Raft's retries make that safe.
 * A message that encodes to more than {@link #MAX_FRAME} bytes is dropped before it is queued: the peer
 * would refuse it by closing the connection, losing every frame queued behind it. Each peer's queue is also held to
 * {@link #MAX_QUEUED_BYTES}: a count alone let a peer that stopped reading pin 10,000 frames of up to 4 MiB of
 * commands each, tens of gigabytes, in the sender's heap. On the receiving side a frame's length prefix is not
 * trusted with memory: see {@link #readFrame}.
 * All threads are Java 21 virtual threads.
 */
public final class TcpTransport implements Transport {
    public static final int MAX_FRAME = 64 << 20;
    private static final int QUEUE_CAPACITY = 10_000;
    /** Most bytes of frames waiting for one peer. Two full size frames, so a snapshot is never refused for size alone. */
    public static final long MAX_QUEUED_BYTES = 2L * MAX_FRAME;
    /** Frames up to this size are read into an array allocated from the length prefix; a larger one grows as it arrives. */
    static final int EAGER_FRAME_BYTES = 1 << 20;
    /**
     * How long an inbound connection may stay silent before its first message from a peer. A peer connects only when
     * it has a frame to send and writes it at once, so a connection quiet this long is not one; once a peer's
     * message arrives, the connection may idle for as long as the peer has nothing to say.
     */
    public static final int FIRST_MESSAGE_TIMEOUT_MS = 5_000;

    private final String selfId;
    private final Consumer<Message> inbound;
    private final ServerSocket server;
    private final Map<String, Peer> peers = new HashMap<>();
    private final Set<Socket> inboundSockets = ConcurrentHashMap.newKeySet();
    /** Each peer's newest inbound connection, by the sender id of its first message (see {@link #readLoop}). */
    private final Map<String, Socket> latestInbound = new ConcurrentHashMap<>();
    private volatile boolean closed;

    public TcpTransport(String selfId, InetSocketAddress bind, Map<String, InetSocketAddress> peerAddresses,
                        Consumer<Message> inbound) throws IOException {
        this.selfId = selfId;
        this.inbound = inbound;
        this.server = new ServerSocket();
        try {
            server.setReuseAddress(true);
            server.bind(bind);
        } catch (IOException | RuntimeException e) {
            // Such as the Raft port being taken. The socket was already open, and nobody else holds it to close it:
            // every failed start used to leave one more descriptor behind until a garbage collection found it.
            server.close();
            throw e;
        }
        peerAddresses.forEach((id, addr) -> {
            if (!id.equals(selfId)) peers.put(id, new Peer(addr));
        });
        Thread.ofVirtual().name("raft-accept-" + selfId).start(this::acceptLoop);
        peers.values().forEach(p -> Thread.ofVirtual().name("raft-send-" + selfId).start(p::sendLoop));
    }

    @Override
    public void send(String to, Message m) {
        Peer p = peers.get(to);
        if (p == null || closed) return;
        byte[] frame = Codec.encode(m);
        if (frame.length > MAX_FRAME) {
            System.err.println(selfId + ": dropping a " + frame.length + " byte " + m.getClass().getSimpleName()
                    + " to " + to + ", over the " + MAX_FRAME + " byte frame limit");
            return;
        }
        p.enqueue(frame); // full queue: drop, Raft will retry
    }

    /** Bytes of frames waiting to be written to a peer, for tests and monitoring. */
    public long queuedBytes(String to) {
        Peer p = peers.get(to);
        return p == null ? 0 : p.queuedBytes.get();
    }

    private void acceptLoop() {
        while (!closed) {
            try {
                Socket s = server.accept();
                s.setTcpNoDelay(true);
                s.setSoTimeout(FIRST_MESSAGE_TIMEOUT_MS);
                inboundSockets.add(s);
                Thread.ofVirtual().start(() -> readLoop(s));
            } catch (IOException e) {
                if (!closed) sleep(50);
            }
        }
    }

    /**
     * Reads frames until the connection ends. A peer has one connection to us at a time, so once a peer's new
     * connection delivers a message, its previous one is closed. Without that, a connection whose peer lost power or
     * dropped off the network (no FIN ever arrives, and nothing sets a read timeout) was read from forever, and every
     * such reboot or partition left one more socket and thread behind until the node ran out of file descriptors
     * and could no longer open its own log.
     *
     * <p>Until a peer's message arrives the connection has {@link #FIRST_MESSAGE_TIMEOUT_MS} between reads. Without
     * that, a connection that sent nothing, or a length prefix and then nothing, was read from forever, and anyone who
     * could reach the Raft port could use up the node's file descriptors that way, as a vanished peer used to.
     *
     * <p>A connection whose first message is not from a configured peer is closed at once. It used to be kept, with
     * the timeout above between reads, so a sender that named an unknown node and wrote a message every few seconds
     * held its socket and thread forever, and opening many such connections used up the descriptors all the same.
     * A later message that names a different sender than the first also closes the connection, undelivered.
     */
    private void readLoop(Socket s) {
        String peer = null;
        try (s; DataInputStream in = new DataInputStream(new BufferedInputStream(s.getInputStream()))) {
            while (!closed) {
                Message m = Codec.decode(readFrame(in));
                if (peer == null) {
                    // Not one of our peers (another cluster, or anyone else who reached the port): RaftNode would drop
                    // every message anyway, so close now rather than keep a socket and thread for each such sender.
                    if (!peers.containsKey(m.from())) return;
                    peer = m.from();
                    s.setSoTimeout(0); // a peer's connection may idle: a follower's peers often have nothing to send
                    closeQuietly(latestInbound.put(peer, s));
                } else if (!peer.equals(m.from())) {
                    // A connection carries one peer's messages. One that named b and then wrote as c used to be served
                    // as both, outside the bookkeeping above: c's own reconnects never closed it, so it kept speaking
                    // for c after c's real connection replaced its previous one.
                    return;
                }
                inbound.accept(m);
            }
        } catch (IOException | RuntimeException e) {
            // connection dropped or garbage received: close it, the peer will reconnect
        } finally {
            inboundSockets.remove(s);
            if (peer != null) latestInbound.remove(peer, s);
        }
    }

    /**
     * Reads one length prefixed frame. The prefix is only a claim until the bytes arrive, and anyone who can reach
     * the Raft port can make it: allocating the claimed size up front let a hundred connections that each sent "64
     * MiB follows" and then nothing pin 6.4 GB of heap and take the node down. So a frame over
     * {@link #EAGER_FRAME_BYTES} is read in pieces and memory grows only with what the sender has really sent.
     * Throws on a length outside 1..{@link #MAX_FRAME} and on a stream that ends mid frame.
     */
    public static byte[] readFrame(DataInputStream in) throws IOException {
        int len = in.readInt();
        if (len <= 0 || len > MAX_FRAME) throw new IOException("bad frame length " + len);
        if (len <= EAGER_FRAME_BYTES) {
            byte[] frame = new byte[len];
            in.readFully(frame);
            return frame;
        }
        byte[] frame = in.readNBytes(len);
        if (frame.length != len) throw new EOFException("frame of " + len + " bytes ended after " + frame.length);
        return frame;
    }

    @Override
    public void close() {
        closed = true;
        try {
            server.close();
        } catch (IOException ignored) {
            // shutting down
        }
        for (Socket s : inboundSockets) closeQuietly(s);
        for (Peer p : peers.values()) p.shutdown();
    }

    private static void closeQuietly(Socket s) {
        try {
            if (s != null) s.close();
        } catch (IOException ignored) {
            // best effort
        }
    }

    private static void sleep(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private final class Peer {
        final InetSocketAddress address;
        final BlockingQueue<byte[]> queue = new ArrayBlockingQueue<>(QUEUE_CAPACITY);
        final AtomicLong queuedBytes = new AtomicLong();
        volatile Socket socket;
        volatile Thread thread;

        Peer(InetSocketAddress address) {
            this.address = address;
        }

        /** Queues the frame unless the queue is full by count or by bytes. The bytes are reserved first. */
        void enqueue(byte[] frame) {
            if (queuedBytes.addAndGet(frame.length) > MAX_QUEUED_BYTES || !queue.offer(frame)) {
                queuedBytes.addAndGet(-frame.length);
            }
        }

        byte[] dequeued(byte[] frame) {
            if (frame != null) queuedBytes.addAndGet(-frame.length);
            return frame;
        }

        void sendLoop() {
            thread = Thread.currentThread();
            DataOutputStream out = null;
            while (!closed) {
                byte[] frame;
                try {
                    frame = dequeued(queue.take());
                } catch (InterruptedException e) {
                    return;
                }
                try {
                    if (out == null) out = connect();
                    out.writeInt(frame.length);
                    out.write(frame);
                    byte[] next;
                    while ((next = dequeued(queue.poll())) != null) { // batch whatever is already queued
                        out.writeInt(next.length);
                        out.write(next);
                    }
                    out.flush();
                } catch (IOException e) {
                    closeQuietly(socket);
                    socket = null;
                    out = null;
                    while (dequeued(queue.poll()) != null) {
                        // stale messages are useless after a reconnect
                    }
                    sleep(100);
                }
            }
        }

        DataOutputStream connect() throws IOException {
            Socket s = new Socket();
            try {
                s.connect(address, 500);
                s.setTcpNoDelay(true);
            } catch (IOException e) {
                closeQuietly(s);
                throw e;
            }
            socket = s;
            return new DataOutputStream(new BufferedOutputStream(s.getOutputStream(), 64 * 1024));
        }

        void shutdown() {
            closeQuietly(socket);
            Thread t = thread;
            if (t != null) t.interrupt();
        }
    }
}
