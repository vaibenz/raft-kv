package raftkv;

import java.util.Arrays;
import java.util.List;
import raftkv.core.LogEntry;
import raftkv.core.Message;
import raftkv.transport.Codec;

public class CodecTest {
    @Test
    public void roundTripsEveryMessageType() {
        List<Message> messages = List.of(
                new Message.RequestVote(7, "n1", 42, 6, false),
                new Message.RequestVote(8, "n1", 42, 6, true, 31),
                new Message.VoteReply(7, "n2", true, false),
                new Message.VoteReply(7, "n2", false, true, 31),
                new Message.AppendEntries(9, "n3", 10, 8,
                        List.of(new LogEntry(9, "a".getBytes()), new LogEntry(9, new byte[0])), 9, 123),
                new Message.AppendEntries(9, "n3", 0, 0, List.of(), 0, 0),
                new Message.AppendReply(9, "n4", false, 0, 5, 3, 77),
                new Message.InstallSnapshot(10, "n1", 500, 9, "image".getBytes(), 12),
                new Message.SnapshotReply(10, "n2", 500, 12));
        for (Message m : messages) {
            byte[] wire = Codec.encode(m);
            Message back = Codec.decode(wire);
            Check.equal(m.getClass(), back.getClass(), "type");
            Check.isTrue(Arrays.equals(wire, Codec.encode(back)), "re-encoding is identical for " + m);
            boolean hasBytes = m instanceof Message.AppendEntries || m instanceof Message.InstallSnapshot;
            if (!hasBytes) Check.equal(m, back, "fields"); // byte[] has identity equals
        }
        Message.AppendEntries a = (Message.AppendEntries) Codec.decode(Codec.encode(messages.get(4)));
        Check.equal("a", new String(a.entries().get(0).command()), "entry payload");
        Check.isTrue(a.entries().get(1).isNoop(), "no-op entry preserved");
    }

    @Test
    public void rejectsGarbage() {
        try {
            Codec.decode(new byte[] {99, 1, 2});
            throw new AssertionError("expected failure");
        } catch (RuntimeException expected) {
            // ok
        }
    }

    /**
     * Every strict prefix of a valid frame is truncated and must be refused, and so must a frame with a byte left
     * over: that means the two ends disagree on the format, and the leftover field would be silently dropped.
     */
    @Test
    public void rejectsTruncatedAndOverlongFrames() {
        List<Message> messages = List.of(
                new Message.RequestVote(7, "n1", 42, 6, true),
                new Message.VoteReply(7, "n2", true, false),
                new Message.AppendEntries(9, "n3", 10, 8, List.of(new LogEntry(9, "abc".getBytes())), 9, 123),
                new Message.AppendReply(9, "n4", false, 0, 5, 3, 77),
                new Message.InstallSnapshot(10, "n1", 500, 9, "image".getBytes(), 12),
                new Message.SnapshotReply(10, "n2", 500, 12));
        for (Message m : messages) {
            byte[] wire = Codec.encode(m);
            for (int len = 0; len < wire.length; len++) {
                expectRejected(Arrays.copyOf(wire, len), m.getClass().getSimpleName() + " cut to " + len + " bytes");
            }
            expectRejected(Arrays.copyOf(wire, wire.length + 1), m.getClass().getSimpleName() + " with a trailing byte");
        }
    }

    /**
     * A frame is checked against the frame cap, but the entry and snapshot lengths inside it are only claims, and
     * anyone who reaches the Raft port can make them. Each is checked against the bytes really left before anything
     * is allocated: without that, a 64 byte AppendEntries claiming a 2 GiB entry asked for the array at once and the
     * read thread died of an OutOfMemoryError, which is not an exception the transport closes the connection on.
     * Truncating a valid frame never reaches that check, since the length it carries is still a small one.
     */
    @Test
    public void rejectsLengthsLongerThanTheFrame() {
        byte[] append = Codec.encode(new Message.AppendEntries(9, "n3", 10, 8,
                List.of(new LogEntry(9, "abc".getBytes())), 9, 123));
        int entryLength = append.length - 3 - 4; // the last entry's command, after its length prefix
        for (int lie : new int[] {Integer.MAX_VALUE, 4, -1}) {
            byte[] bad = append.clone();
            java.nio.ByteBuffer.wrap(bad).putInt(entryLength, lie);
            expectRejected(bad, "AppendEntries entry claiming " + lie + " bytes");
        }
        byte[] snapshot = Codec.encode(new Message.InstallSnapshot(10, "n1", 500, 9, "image".getBytes(), 12));
        int imageLength = snapshot.length - 5 - 4;
        for (int lie : new int[] {Integer.MAX_VALUE, 6, -1}) {
            byte[] bad = snapshot.clone();
            java.nio.ByteBuffer.wrap(bad).putInt(imageLength, lie);
            expectRejected(bad, "InstallSnapshot image claiming " + lie + " bytes");
        }
        byte[] counted = Codec.encode(new Message.AppendEntries(9, "n3", 10, 8, List.of(), 9, 123));
        java.nio.ByteBuffer.wrap(counted).putInt(counted.length - 4, Integer.MAX_VALUE);
        expectRejected(counted, "AppendEntries claiming 2^31 - 1 entries and holding none");
    }

    private static void expectRejected(byte[] frame, String what) {
        try {
            Codec.decode(frame);
        } catch (RuntimeException expected) {
            return;
        }
        throw new AssertionError(what + " was accepted");
    }
}
