package raftkv.lsm;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.BufferUnderflowException;
import java.util.ArrayList;
import java.util.List;
import raftkv.io.Disk;

/**
 * The single source of truth for which table files make up the store, and the point up to which the store is
 * durable ({@code appliedIndex} and {@code appliedTerm}, which are opaque to the store and mean "Raft log
 * position" to its owner).
 *
 * <p>It is replaced atomically on every flush and compaction, so a crash leaves either the old version or the
 * new one. Table files that are not named in the current manifest (written by a flush or compaction that never
 * committed, or replaced by one that did) are garbage and are deleted on open.
 */
record Manifest(long appliedIndex, long appliedTerm, long nextFileId, List<SsTable.Meta> tables) {
    static final String FILE = "MANIFEST";
    private static final int MAGIC = 0x4d414e49; // "MANI"

    static Manifest empty() {
        return new Manifest(0, 0, 1, List.of());
    }

    void save(Disk disk) {
        int size = 4 + 8 + 8 + 8 + 4;
        for (SsTable.Meta t : tables) size += 8 + 4 + 8 + 4 + t.smallest().length + 4 + t.largest().length + 8;
        ByteBuffer b = ByteBuffer.allocate(size + 4);
        b.putInt(MAGIC).putLong(appliedIndex).putLong(appliedTerm).putLong(nextFileId).putInt(tables.size());
        for (SsTable.Meta t : tables) {
            b.putLong(t.id()).putInt(t.level()).putLong(t.size());
            b.putInt(t.smallest().length).put(t.smallest());
            b.putInt(t.largest().length).put(t.largest());
            b.putLong(t.entries());
        }
        b.putInt(SsTable.crc(b.array(), 0, size));
        disk.writeAtomically(FILE, b.array());
    }

    static Manifest load(Disk disk) throws IOException {
        if (!disk.exists(FILE)) return empty();
        byte[] data = disk.readAll(FILE);
        // Check the checksum before trusting any field: a damaged table count must not size an allocation.
        if (data.length < 4 + 8 + 8 + 8 + 4 + 4) throw new IOException("truncated manifest");
        int body = data.length - 4;
        if (ByteBuffer.wrap(data, body, 4).getInt() != SsTable.crc(data, 0, body)) {
            throw new IOException("manifest checksum mismatch");
        }
        try {
            ByteBuffer b = ByteBuffer.wrap(data, 0, body);
            if (b.getInt() != MAGIC) throw new IOException("bad manifest magic");
            long index = b.getLong(), term = b.getLong(), next = b.getLong();
            int n = b.getInt();
            if (n < 0) throw new IOException("negative table count in manifest");
            List<SsTable.Meta> tables = new ArrayList<>(Math.min(n, 1024));
            for (int i = 0; i < n; i++) {
                long id = b.getLong();
                int level = b.getInt();
                long size = b.getLong();
                byte[] smallest = new byte[b.getInt()];
                b.get(smallest);
                byte[] largest = new byte[b.getInt()];
                b.get(largest);
                tables.add(new SsTable.Meta(id, level, size, smallest, largest, b.getLong()));
            }
            if (b.hasRemaining()) throw new IOException("trailing bytes in manifest");
            checkTables(next, tables);
            return new Manifest(index, term, next, List.copyOf(tables));
        } catch (BufferUnderflowException | NegativeArraySizeException e) {
            throw new IOException("truncated manifest", e);
        }
    }

    /** Deepest level a manifest may name. Level limits grow tenfold per level, so real stores stay far above this. */
    static final int MAX_LEVEL = 32;

    /**
     * The checksum only proves the manifest is the one that was written, not that the table set in it can work, and
     * every read and write trusts that set. Refused here, a bad one names what is wrong; accepted, a table id at or past
     * nextFileId had the next flush truncate that live table in place, a negative level escaped open as an
     * IndexOutOfBoundsException with the tables before it left open, and two overlapping tables in one level of 1 or
     * deeper made a lookup's binary search pick one of them and miss keys held only by the other.
     */
    private static void checkTables(long next, List<SsTable.Meta> tables) throws IOException {
        java.util.Set<Long> ids = new java.util.HashSet<>();
        java.util.Map<Integer, List<SsTable.Meta>> levels = new java.util.TreeMap<>();
        for (SsTable.Meta t : tables) {
            if (t.id() < 1 || t.id() >= next)
                throw new IOException("manifest names table " + t.id() + " outside the ids handed out (next is " + next + ")");
            if (!ids.add(t.id())) throw new IOException("manifest names table " + t.id() + " twice");
            if (t.level() < 0 || t.level() > MAX_LEVEL)
                throw new IOException("manifest puts table " + t.id() + " at level " + t.level());
            if (Entry.KEY_ORDER.compare(t.smallest(), t.largest()) > 0)
                throw new IOException("manifest gives table " + t.id() + " a smallest key above its largest");
            if (t.level() > 0) levels.computeIfAbsent(t.level(), l -> new ArrayList<>()).add(t);
        }
        for (List<SsTable.Meta> run : levels.values()) {
            run.sort((x, y) -> Entry.KEY_ORDER.compare(x.smallest(), y.smallest()));
            for (int i = 1; i < run.size(); i++) {
                if (Entry.KEY_ORDER.compare(run.get(i - 1).largest(), run.get(i).smallest()) >= 0)
                    throw new IOException("manifest has tables " + run.get(i - 1).id() + " and " + run.get(i).id()
                            + " overlapping in level " + run.get(i).level());
            }
        }
    }
}
