package raftkv;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;
import raftkv.core.LogEntry;
import raftkv.storage.FileStorage;

public class FileStorageTest {
    private static LogEntry e(long term, String cmd) { return new LogEntry(term, cmd.getBytes()); }

    @Test
    public void persistsTermVoteAndLogAcrossRestart() throws IOException {
        Path dir = Files.createTempDirectory("raftkv");
        try (FileStorage s = new FileStorage(dir)) {
            s.setTermAndVote(5, "n2");
            s.append(List.of(e(1, "a"), e(1, "b"), e(5, "c")));
            s.sync();
        }
        try (FileStorage s = new FileStorage(dir)) {
            Check.equal(5L, s.term(), "term");
            Check.equal("n2", s.votedFor(), "vote");
            Check.equal(3L, s.lastIndex(), "log length");
            Check.equal("c", new String(s.get(3).command()), "last entry");
            Check.equal(5L, s.lastTerm(), "last term");
        }
    }

    @Test
    public void truncationIsDurable() throws IOException {
        Path dir = Files.createTempDirectory("raftkv");
        try (FileStorage s = new FileStorage(dir)) {
            s.append(List.of(e(1, "a"), e(1, "b"), e(1, "c")));
            s.truncateFrom(2);
            s.append(List.of(e(2, "x")));
            s.sync();
        }
        try (FileStorage s = new FileStorage(dir)) {
            Check.equal(2L, s.lastIndex(), "length after truncate and append");
            Check.equal("x", new String(s.get(2).command()), "replacement entry");
        }
    }

    @Test
    public void tornTailWriteIsDiscarded() throws IOException {
        Path dir = Files.createTempDirectory("raftkv");
        try (FileStorage s = new FileStorage(dir)) {
            s.append(List.of(e(1, "a"), e(1, "b")));
            s.sync();
        }
        // Simulate a crash in the middle of writing a third record.
        try (FileChannel ch = FileChannel.open(dir.resolve("log"), StandardOpenOption.APPEND)) {
            ch.write(java.nio.ByteBuffer.wrap(new byte[] {0, 0, 0, 5, 0, 0, 0}));
        }
        try (FileStorage s = new FileStorage(dir)) {
            Check.equal(2L, s.lastIndex(), "partial record dropped");
            s.append(List.of(e(2, "c")));
            s.sync();
        }
        try (FileStorage s = new FileStorage(dir)) {
            Check.equal(3L, s.lastIndex(), "appends continue cleanly after recovery");
            Check.equal("c", new String(s.get(3).command()), "new entry intact");
        }
    }

    /**
     * A torn tail is cut off the file on open, not only skipped in memory. Appends then go where the tail began, and
     * a tail longer than what is appended next would otherwise stay behind it. A command is client data, so the torn
     * one can hold the bytes of a whole, well formed record: here it is cut right after one, which the next append
     * ("c", 17 bytes) leaves lying exactly where the record after "c" would start. Without the cut, the next open read
     * it as entry 3, an entry of term 9 that no leader ever sent.
     */
    @Test
    public void aTornTailIsCutOffSoItsBytesCannotBecomeAnEntry() throws IOException {
        Path dir = Files.createTempDirectory("raftkv");
        try (FileStorage s = new FileStorage(dir)) {
            s.append(List.of(e(1, "a")));
            s.sync();
        }
        byte[] phantom = "phantom".getBytes();
        java.nio.ByteBuffer inner = java.nio.ByteBuffer.allocate(4 + 8 + phantom.length + 4);
        inner.putInt(phantom.length).putLong(9).put(phantom);
        java.util.zip.CRC32C crc = new java.util.zip.CRC32C();
        crc.update(inner.array(), 4, 8 + phantom.length);
        inner.putInt((int) crc.getValue());
        // A record of term 1 whose command is 5 bytes and then the record above, torn right after it.
        java.nio.ByteBuffer torn = java.nio.ByteBuffer.allocate(4 + 8 + 5 + inner.capacity());
        torn.putInt(5 + inner.capacity() + 100).putLong(1).put("xxxxx".getBytes()).put(inner.array());
        try (FileChannel ch = FileChannel.open(dir.resolve("log"), StandardOpenOption.APPEND)) {
            ch.write(java.nio.ByteBuffer.wrap(torn.array()));
        }
        try (FileStorage s = new FileStorage(dir)) {
            Check.equal(1L, s.lastIndex(), "torn record dropped");
            s.append(List.of(e(2, "c")));
            s.sync();
        }
        try (FileStorage s = new FileStorage(dir)) {
            Check.equal(2L, s.lastIndex(), "nothing after the entry appended since");
            Check.equal(2L, s.lastTerm(), "last term");
        }
    }

    @Test
    public void corruptRecordIsDetectedByChecksum() throws IOException {
        Path dir = Files.createTempDirectory("raftkv");
        try (FileStorage s = new FileStorage(dir)) {
            s.append(List.of(e(1, "aaaa"), e(1, "bbbb")));
            s.sync();
        }
        byte[] data = Files.readAllBytes(dir.resolve("log"));
        data[data.length - 6] ^= 0x40; // flip a bit inside the second record's payload
        Files.write(dir.resolve("log"), data);
        try (FileStorage s = new FileStorage(dir)) {
            Check.equal(1L, s.lastIndex(), "corrupt record rejected");
        }
    }

    @Test
    public void lostOrCutLogIsRefusedNotReadAsEmpty() throws IOException {
        Path dir = Files.createTempDirectory("raftkv");
        try (FileStorage s = new FileStorage(dir)) {
            s.setTermAndVote(3, "n2");
            s.append(List.of(e(3, "acked")));
            s.sync();
        }
        Files.delete(dir.resolve("log"));
        expectCorrupt(dir, "log deleted next to a saved term and vote");

        dir = Files.createTempDirectory("raftkv");
        try (FileStorage s = new FileStorage(dir)) {
            s.setTermAndVote(3, "n2");
            s.append(List.of(e(3, "acked")));
            s.sync();
        }
        Files.write(dir.resolve("log"), new byte[10]);
        expectCorrupt(dir, "log cut to 10 bytes");

        dir = Files.createTempDirectory("raftkv"); // a brand new store still starts
        try (FileStorage s = new FileStorage(dir)) {
            Check.equal(0L, s.lastIndex(), "fresh store has an empty log");
        }
        try (FileStorage s = new FileStorage(dir)) {
            Check.equal(0L, s.lastIndex(), "fresh store reopens");
        }
    }

    /** A file body followed by its CRC32C, as FileStorage writes the meta and snapshot files. */
    private static byte[] withCrc(byte[] body) {
        java.util.zip.CRC32C c = new java.util.zip.CRC32C();
        c.update(body);
        return java.nio.ByteBuffer.allocate(body.length + 4).put(body).putInt((int) c.getValue()).array();
    }

    private static void expectCorrupt(Path dir, String what) {
        try (FileStorage s = new FileStorage(dir)) {
            throw new AssertionError(what + ": opened a damaged store, term " + s.term());
        } catch (IOException expected) {
            // refused cleanly, not with an OutOfMemoryError or a half loaded store
        }
    }

    @Test
    public void damagedMetaOrSnapshotLengthIsRefusedBeforeAllocating() throws IOException {
        // Checksums that match, so only the length check stands between the bad length and an allocation.
        Path dir = Files.createTempDirectory("raftkv");
        Files.write(dir.resolve("meta"), withCrc(java.nio.ByteBuffer.allocate(12).putLong(3)
                .putInt(Integer.MAX_VALUE).array()));
        expectCorrupt(dir, "vote length 2^31 - 1");

        dir = Files.createTempDirectory("raftkv");
        Files.write(dir.resolve("snapshot"), withCrc(java.nio.ByteBuffer.allocate(20).putLong(7).putLong(2)
                .putInt(Integer.MAX_VALUE).array()));
        expectCorrupt(dir, "snapshot length 2^31 - 1");

        dir = Files.createTempDirectory("raftkv");
        Files.write(dir.resolve("meta"), withCrc(java.nio.ByteBuffer.allocate(13).putLong(3).putInt(0)
                .put((byte) 9).array()));
        expectCorrupt(dir, "meta with a byte after the vote");
    }

    /**
     * installSnapshot saves the snapshot file and then rewrites the log, so a crash between the two leaves the old log,
     * which starts before the snapshot. Its entries after the snapshot may be kept only if its entry at the snapshot's
     * index has the snapshot's term. With another term the log is from a conflicting history: kept, its stale entries
     * of term 1 would sit after a term 2 snapshot, the node would report a last log term of 1, and it would vote for a
     * candidate that lacks the committed entry at index 3.
     */
    @Test
    public void aLogLeftBehindByASnapshotIsKeptOnlyIfItAgreesWithIt() throws IOException {
        for (long snapTerm : new long[] {1, 2}) {
            Path dir = Files.createTempDirectory("raftkv");
            try (FileStorage s = new FileStorage(dir)) {
                s.append(List.of(e(1, "a"), e(1, "b"), e(1, "c"), e(1, "d"), e(1, "e")));
                s.sync();
            }
            byte[] image = "image".getBytes();
            Files.write(dir.resolve("snapshot"), withCrc(java.nio.ByteBuffer.allocate(20 + image.length).putLong(3)
                    .putLong(snapTerm).putInt(image.length).put(image).array()));
            for (int open = 0; open < 2; open++) { // the second open reads the log the first one rewrote
                try (FileStorage s = new FileStorage(dir)) {
                    Check.equal(3L, s.snapshotIndex(), "snapshot index");
                    Check.equal(snapTerm, s.snapshotTerm(), "snapshot term");
                    if (snapTerm == 1) {
                        Check.equal(5L, s.lastIndex(), "entries after an agreeing snapshot are kept");
                        Check.equal("d", new String(s.get(4).command()), "first entry after the snapshot");
                    } else {
                        Check.equal(3L, s.lastIndex(), "nothing kept from a log that conflicts with the snapshot");
                        Check.equal(2L, s.lastTerm(), "last log term");
                    }
                }
            }
        }
    }

    @Test
    public void metaChecksumIsCheckedAndGoodFilesStillLoad() throws IOException {
        Path dir = Files.createTempDirectory("raftkv");
        try (FileStorage s = new FileStorage(dir)) {
            s.setTermAndVote(4, "n3");
        }
        try (FileStorage s = new FileStorage(dir)) {
            Check.equal(4L, s.term(), "term reloads");
            Check.equal("n3", s.votedFor(), "vote reloads");
        }
        byte[] meta = Files.readAllBytes(dir.resolve("meta"));
        meta[9] ^= 0x01; // inside the vote length
        Files.write(dir.resolve("meta"), meta);
        expectCorrupt(dir, "meta with a flipped length bit");
    }

    /**
     * A node killed (kill -9, as cluster.sh kill does) after writing meta.tmp or snapshot.tmp and before renaming it
     * leaves the whole file behind, and nothing deletes it on open. The next atomic write reuses the name, so it must
     * empty the file first: written over the old contents, a shorter meta or snapshot kept the tail of the longer one
     * after its own checksum, and once renamed into place the node refused to start with a "corrupt" file it had just
     * written. Here the leftovers hold a longer vote and a larger image than what is written next.
     */
    @Test
    public void anAtomicWriteIsNotSpoiledByATempFileLeftBehind() throws IOException {
        Path other = Files.createTempDirectory("raftkv");
        try (FileStorage s = new FileStorage(other)) {
            s.append(List.of(e(1, "a"), e(1, "b")));
            s.setTermAndVote(2, "a-node-with-a-long-id");
            s.compact(2, 1, "a much larger snapshot image than the next one".getBytes());
        }
        Path dir = Files.createTempDirectory("raftkv");
        try (FileStorage s = new FileStorage(dir)) {
            s.append(List.of(e(1, "a"), e(1, "b")));
            s.sync();
        }
        Files.copy(other.resolve("meta"), dir.resolve("meta.tmp"));
        Files.copy(other.resolve("snapshot"), dir.resolve("snapshot.tmp"));
        try (FileStorage s = new FileStorage(dir)) {
            s.setTermAndVote(3, "n2");
            s.compact(1, 1, "small".getBytes());
        }
        try (FileStorage s = new FileStorage(dir)) {
            Check.equal(3L, s.term(), "term");
            Check.equal("n2", s.votedFor(), "vote");
            Check.equal(1L, s.snapshotIndex(), "snapshot index");
            Check.equal("small", new String(s.snapshotData()), "snapshot image");
            Check.equal(2L, s.lastIndex(), "log");
        }
    }
}
