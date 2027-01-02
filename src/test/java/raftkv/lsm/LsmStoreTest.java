package raftkv.lsm;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.TreeMap;
import raftkv.Check;
import raftkv.Test;
import raftkv.io.RealDisk;

public class LsmStoreTest {
    private static byte[] b(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    private static String s(byte[] b) {
        return b == null ? null : new String(b, StandardCharsets.UTF_8);
    }

    private static void checkAgainst(LsmStore store, TreeMap<String, String> model, String where) {
        List<Entry> live = store.liveEntries();
        Check.equal(model.size(), live.size(), where + ": number of live keys");
        int i = 0;
        for (Map.Entry<String, String> e : model.entrySet()) {
            Entry got = live.get(i++);
            Check.equal(e.getKey(), s(got.key()), where + ": key order");
            Check.equal(e.getValue(), s(got.value()), where + ": value of " + e.getKey());
        }
    }

    /**
     * Thousands of random puts, overwrites, deletes and reads against a TreeMap, with sizes so small that flushes and
     * compactions at every level happen constantly. Then the store is reopened from disk and checked again.
     */
    @Test
    public void matchesAModelThroughFlushesCompactionsAndReopen() throws IOException {
        Path dir = Files.createTempDirectory("lsm");
        Random r = new Random(42);
        TreeMap<String, String> model = new TreeMap<>();
        LsmStore store = LsmStore.open(new RealDisk(dir), LsmStore.Options.tiny());
        for (int op = 0; op < 30_000; op++) {
            String key = "key" + r.nextInt(700);
            int kind = r.nextInt(10);
            if (kind < 5) {
                String v = "v" + op + "-" + "x".repeat(r.nextInt(40));
                store.put(b(key), b(v));
                model.put(key, v);
            } else if (kind < 7) {
                store.delete(b(key));
                model.remove(key);
            } else {
                Check.equal(model.get(key), s(store.get(b(key))), "read of " + key + " at op " + op);
            }
            if (store.shouldFlush()) {
                store.setApplied(op, 1);
                store.flush();
            }
        }
        checkAgainst(store, model, "before reopen");
        LsmStore.Stats st = store.stats();
        Check.isTrue(st.flushes > 50 && st.compactions > 20, "flushes and compactions happened: " + st.flushes + ", "
                + st.compactions);
        store.setApplied(99_999, 3);
        store.flush();
        String levels = store.describeLevels();
        store.close();

        LsmStore reopened = LsmStore.open(new RealDisk(dir), LsmStore.Options.tiny());
        checkAgainst(reopened, model, "after reopen");
        Check.equal(99_999L, reopened.durableIndex(), "applied index survives");
        Check.equal(3L, reopened.durableTerm(), "applied term survives");
        Check.equal(levels, reopened.describeLevels(), "same tables");
        for (String key : List.of("key1", "key350", "key699", "nope"))
            Check.equal(model.get(key), s(reopened.get(b(key))), "point read after reopen: " + key);
        reopened.close();
    }

    /**
     * The block cache keyed a block by table id * 1,000,000 + block number, so block 1,000,000 of table 1 and
     * block 0 of table 2 shared a key, and a read of table 2 could be answered from table 1's block. One entry per
     * block (a 1 byte block size) gets a table past a million blocks.
     */
    @Test
    public void cachedBlocksOfDifferentTablesNeverCollide() throws IOException {
        Path dir = Files.createTempDirectory("lsm");
        int n = 1_000_001;
        LsmStore.Options o = new LsmStore.Options(256 << 20, 1, 1L << 40, 100, 1L << 40, 10, 16);
        try (LsmStore store = LsmStore.open(new RealDisk(dir), o)) {
            for (int i = 0; i < n; i++) store.put(b(String.format("a%07d", i)), b("1"));
            store.flush(); // table 1: one block per key, so a%1000000 is in block 1,000,000
            store.put(b("b"), b("2"));
            store.flush(); // table 2: b in block 0
            Check.equal(2, store.tableCount(), "two tables, both in level 0");
            Check.equal("1", s(store.get(b("a1000000"))), "last key of table 1");
            Check.equal("2", s(store.get(b("b"))), "only key of table 2, read after table 1's last block");
        }
    }

    @Test
    public void tombstonesDisappearAtTheBottomLevel() throws IOException {
        Path dir = Files.createTempDirectory("lsm");
        LsmStore store = LsmStore.open(new RealDisk(dir), LsmStore.Options.tiny());
        for (int i = 0; i < 2000; i++) store.put(b("k" + i), b("value-" + i));
        store.flush();
        for (int i = 0; i < 2000; i++) store.delete(b("k" + i));
        store.flush();
        for (int round = 0; round < 30; round++) { // churn a few other keys until compaction reaches the bottom
            for (int i = 0; i < 100; i++) store.put(b("other" + i), b("x" + round));
            store.flush();
        }
        Check.equal(100, store.liveEntries().size(), "only the other keys are live");
        long stored = 0;
        for (SsTable.Meta m : Manifest.load(new RealDisk(dir)).tables()) stored += m.entries();
        Check.isTrue(stored < 1000, "deleted keys were purged from disk, " + stored + " entries remain");
        store.close();
    }

    @Test
    public void bloomFilterFalsePositiveRateIsAboutOnePercent() {
        int n = 20_000;
        long[] hashes = new long[n];
        for (int i = 0; i < n; i++) hashes[i] = Bloom.hash(b("present-" + i));
        Bloom bloom = Bloom.decode(Bloom.build(hashes, n, 10).encode());
        for (int i = 0; i < n; i++) Check.isTrue(bloom.mightContain(b("present-" + i)), "no false negatives");
        int falsePositives = 0, probes = 200_000;
        for (int i = 0; i < probes; i++) if (bloom.mightContain(b("absent-" + i))) falsePositives++;
        double rate = (double) falsePositives / probes;
        System.out.printf("    bloom filter, 10 bits per key: %.2f%% false positives%n", rate * 100);
        Check.isTrue(rate < 0.015, "false positive rate " + rate);
    }

    @Test
    public void corruptBlockIsDetectedNotReturned() throws IOException {
        Path dir = Files.createTempDirectory("lsm");
        LsmStore store = LsmStore.open(new RealDisk(dir), LsmStore.Options.tiny());
        for (int i = 0; i < 100; i++) store.put(b(String.format("k%03d", i)), b("value-" + i));
        store.flush();
        store.close();
        Path table;
        try (var files = Files.list(dir)) {
            table = files.filter(p -> p.getFileName().toString().startsWith("sst-")).findFirst().orElseThrow();
        }
        byte[] data = Files.readAllBytes(table);
        data[10] ^= 0x20; // inside the first data block
        Files.write(table, data);
        LsmStore reopened = LsmStore.open(new RealDisk(dir), LsmStore.Options.tiny());
        try {
            reopened.get(b("k000"));
            throw new AssertionError("corrupt block was returned as data");
        } catch (java.io.UncheckedIOException expected) {
            Check.isTrue(expected.getMessage().contains("corrupt"), "reports corruption: " + expected.getMessage());
        }
        reopened.close();
    }

    /**
     * A damaged table count must be reported as a corrupt manifest. It used to be trusted before the checksum was
     * checked, so a negative count escaped as IllegalArgumentException and a huge one tried to allocate gigabytes.
     */
    @Test
    public void corruptManifestCountIsDetectedBeforeAllocating() throws IOException {
        Path dir = Files.createTempDirectory("lsm");
        RealDisk disk = new RealDisk(dir);
        new Manifest(5, 2, 3, List.of(new SsTable.Meta(1, 0, 100, b("a"), b("z"), 10))).save(disk);
        byte[] good = Files.readAllBytes(dir.resolve(Manifest.FILE));
        Check.equal(1, Manifest.load(disk).tables().size(), "intact manifest loads");
        int countOffset = 4 + 8 + 8 + 8;
        for (int bad : new int[] {-1, Integer.MAX_VALUE, 1 << 20}) {
            byte[] data = good.clone();
            java.nio.ByteBuffer.wrap(data).putInt(countOffset, bad);
            Files.write(dir.resolve(Manifest.FILE), data);
            try {
                Manifest.load(disk);
                throw new AssertionError("manifest with table count " + bad + " was accepted");
            } catch (IOException expected) {
                // ok
            }
        }
        byte[] longer = Arrays.copyOf(good, good.length + 1);
        Files.write(dir.resolve(Manifest.FILE), longer);
        try {
            Manifest.load(disk);
            throw new AssertionError("manifest with a trailing byte was accepted");
        } catch (IOException expected) {
            // ok
        }
    }

    /**
     * A manifest with a good checksum can still name a table set the store cannot use: an id the next flush would
     * reuse (truncating that live table), a negative level, or two tables overlapping in a sorted level, where a
     * lookup's binary search finds only one of them. Each is refused when the manifest is loaded.
     */
    @Test
    public void manifestWithAnUnusableTableSetIsRefused() throws IOException {
        Path dir = Files.createTempDirectory("lsm");
        RealDisk disk = new RealDisk(dir);
        SsTable.Meta l0a = new SsTable.Meta(1, 0, 100, b("a"), b("m"), 10);
        SsTable.Meta l0b = new SsTable.Meta(2, 0, 100, b("c"), b("z"), 10); // level 0 tables may overlap
        SsTable.Meta l1a = new SsTable.Meta(3, 1, 100, b("a"), b("f"), 10);
        SsTable.Meta l1b = new SsTable.Meta(4, 1, 100, b("g"), b("z"), 10);
        new Manifest(9, 1, 5, List.of(l0a, l0b, l1b, l1a)).save(disk);
        Check.equal(4, Manifest.load(disk).tables().size(), "a usable table set loads");

        List<List<SsTable.Meta>> bad = List.of(
                List.of(l0a, new SsTable.Meta(5, 1, 100, b("a"), b("b"), 1)), // id 5 is the next one handed out
                List.of(l0a, new SsTable.Meta(1, 1, 100, b("x"), b("y"), 1)), // the same id twice
                List.of(new SsTable.Meta(0, 0, 100, b("a"), b("b"), 1)), // ids start at 1
                List.of(new SsTable.Meta(1, -1, 100, b("a"), b("b"), 1)),
                List.of(new SsTable.Meta(1, Manifest.MAX_LEVEL + 1, 100, b("a"), b("b"), 1)),
                List.of(new SsTable.Meta(1, 2, 100, b("z"), b("a"), 1)), // smallest above largest
                List.of(l1a, new SsTable.Meta(4, 1, 100, b("f"), b("z"), 10)), // shares the key f with l1a
                List.of(l1b, new SsTable.Meta(3, 1, 100, b("a"), b("h"), 10))); // overlaps l1b, listed after it
        for (List<SsTable.Meta> tables : bad) {
            new Manifest(9, 1, 5, tables).save(disk);
            try {
                Manifest.load(disk);
                throw new AssertionError("accepted the table set " + tables);
            } catch (IOException expected) {
                Check.isTrue(expected.getMessage().startsWith("manifest "), "says what is wrong: " + expected.getMessage());
            }
        }
    }

    /**
     * The memtable's size must be what it holds, not how many writes it has seen. Rewriting a few keys (as every
     * client's session key is rewritten on each of its commands) used to count every write, so a 2 KB memtable
     * holding three small keys asked to be flushed after a few dozen writes.
     */
    @Test
    public void overwritesDoNotFillTheMemtable() throws IOException {
        Path dir = Files.createTempDirectory("lsm");
        LsmStore store = LsmStore.open(new RealDisk(dir), LsmStore.Options.tiny()); // 2048 byte memtable
        for (int i = 0; i < 5000; i++) {
            store.put(b("hot" + i % 3), b("v" + i + "-" + "x".repeat(50)));
            if (i % 7 == 0) store.delete(b("hot" + i % 3));
            Check.isTrue(!store.shouldFlush(), "three keys fill the memtable after " + i + " writes");
        }
        store.put(b("big"), b("y".repeat(3000)));
        Check.isTrue(store.shouldFlush(), "a value larger than the memtable fills it");
        store.put(b("big"), b("small"));
        Check.isTrue(!store.shouldFlush(), "overwriting the large value frees its bytes");
        Check.equal(0L, store.stats().flushes, "nothing was flushed");
        store.close();
    }

    /** Each of these used to be accepted: l0Trigger 0 crashed the first flush, levelBaseBytes 0 hung it. */
    @Test
    public void optionsThatCannotWorkAreRefused() {
        int[][] bad = {{0, 256, 4096, 3, 12_288, 10, 32}, {2048, 0, 4096, 3, 12_288, 10, 32},
                {2048, 256, 0, 3, 12_288, 10, 32}, {2048, 256, 4096, 0, 12_288, 10, 32},
                {2048, 256, 4096, -1, 12_288, 10, 32}, {2048, 256, 4096, 3, 0, 10, 32},
                {2048, 256, 4096, 3, 12_288, 0, 32}, {2048, 256, 4096, 3, 12_288, 10, -1},
                {2048, 256, 4096, 3, 12_288, LsmStore.Options.MAX_BITS_PER_KEY + 1, 32},
                {2048, 256, 4096, 3, 12_288, 1 << 30, 32}};
        for (int[] o : bad) {
            try {
                new LsmStore.Options(o[0], o[1], o[2], o[3], o[4], o[5], o[6]);
                throw new AssertionError("accepted " + Arrays.toString(o));
            } catch (IllegalArgumentException expected) {
                // refused when built
            }
        }
        new LsmStore.Options(1, 1, 1, 1, 1, 1, 0); // the smallest values that still work
    }

    /** The largest bitsPerKey allowed still flushes, compacts and finds every key. 1 << 30 used to fail the flush. */
    @Test
    public void theMostBloomBitsPerKeyStillWork() throws IOException {
        Path dir = Files.createTempDirectory("lsm");
        LsmStore.Options o = new LsmStore.Options(2048, 256, 4096, 3, 12_288, LsmStore.Options.MAX_BITS_PER_KEY, 32);
        LsmStore store = LsmStore.open(new RealDisk(dir), o);
        for (int i = 0; i < 2000; i++) {
            store.put(b("k" + i), b("v" + i));
            if (store.shouldFlush()) store.flush();
        }
        store.flush();
        Check.isTrue(store.stats().compactions > 0, "compacted");
        for (int i = 0; i < 2000; i++) Check.equal("v" + i, new String(store.get(b("k" + i)), StandardCharsets.UTF_8), "k" + i);
        Check.equal(null, store.get(b("absent")), "absent key");
        store.close();
    }

    @Test
    public void restoreReplacesEverythingAtomically() throws IOException {
        Path dir = Files.createTempDirectory("lsm");
        LsmStore store = LsmStore.open(new RealDisk(dir), LsmStore.Options.tiny());
        for (int i = 0; i < 500; i++) store.put(b("old" + i), b("x"));
        store.flush();
        List<Entry> image = new ArrayList<>();
        for (int i = 0; i < 300; i++) image.add(new Entry(b(String.format("new%04d", i)), b("y" + i)));
        store.restore(image, 1234, 7);
        Check.equal(300, store.liveEntries().size(), "only the image remains");
        Check.isTrue(store.get(b("old1")) == null, "old data gone");
        store.close();
        LsmStore reopened = LsmStore.open(new RealDisk(dir), LsmStore.Options.tiny());
        Check.equal(1234L, reopened.durableIndex(), "restored position is durable");
        Check.isTrue(Arrays.equals(b("y299"), reopened.get(b("new0299"))), "restored data is durable");
        reopened.close();
    }

    /**
     * A follower installs a snapshot with writes it applied since its last flush still in the memtable, and the image
     * replaces them too: they are older than the image. Kept, an unflushed put shadowed the image's value of the same
     * key, a key the image does not hold came back, and an unflushed delete hid a key the image holds, on every read
     * until the next flush wrote them out over the restored tables for good.
     */
    @Test
    public void restoreDropsWritesStillInTheMemtable() throws IOException {
        Path dir = Files.createTempDirectory("lsm");
        LsmStore store = LsmStore.open(new RealDisk(dir), LsmStore.Options.defaults());
        store.put(b("kept"), b("flushed"));
        store.put(b("deleted"), b("flushed"));
        store.setApplied(5, 1);
        store.flush();
        store.put(b("kept"), b("unflushed")); // applied after the flush, not yet durable
        store.put(b("stray"), b("unflushed"));
        store.delete(b("deleted"));
        store.setApplied(8, 1);
        List<Entry> image = List.of(new Entry(b("deleted"), b("image")), new Entry(b("kept"), b("image")));
        store.restore(image, 100, 2);
        Check.equal("image", s(store.get(b("kept"))), "the image's value, not the unflushed one");
        Check.equal("image", s(store.get(b("deleted"))), "a key the image holds, deleted only in the memtable");
        Check.equal(null, s(store.get(b("stray"))), "a key only the memtable held");
        Check.equal(2, store.liveEntries().size(), "only the image is live");
        store.put(b("after"), b("x"));
        store.setApplied(101, 2);
        store.flush(); // the next flush must not write the old memtable out over the image
        store.close();
        LsmStore reopened = LsmStore.open(new RealDisk(dir), LsmStore.Options.defaults());
        Check.equal("image", s(reopened.get(b("kept"))), "the image's value after a flush and reopen");
        Check.equal("image", s(reopened.get(b("deleted"))), "the image's key after a flush and reopen");
        Check.equal(null, s(reopened.get(b("stray"))), "no stray key after a flush and reopen");
        Check.equal(3, reopened.liveEntries().size(), "the image and the one later write");
        reopened.close();
    }

    /** A store in a fresh directory with the keys prefix000 to prefix049, valued "v" + value, flushed as its table 1. */
    private static Path oneTable(String prefix, String value) throws IOException {
        Path dir = Files.createTempDirectory("lsm");
        try (LsmStore store = LsmStore.open(new RealDisk(dir), LsmStore.Options.defaults())) {
            for (int i = 0; i < 50; i++) store.put(b(String.format("%s%03d", prefix, i)), b("v" + value));
            store.flush();
        }
        return dir;
    }

    /**
     * A table file is checked against what the manifest records for it, not only against its own checksums. Another
     * store's table 1 put in place of this store's table 1 is a whole, valid table, and it used to open and be
     * searched with this manifest's key range: every key of the real table read as absent, or, from a table of the
     * same keys written at another time, as the other table's value.
     */
    @Test
    public void aValidTableThatIsNotTheOneTheManifestNamesIsRefused() throws IOException {
        Path mine = oneTable("a", "1");
        String table = SsTable.Meta.fileName(1);
        // Other keys at the same size, so only the last key tells the two apart; then the same keys, other values.
        for (Path other : List.of(oneTable("b", "1"), oneTable("a", "22"))) {
            Files.copy(other.resolve(table), mine.resolve(table), java.nio.file.StandardCopyOption.REPLACE_EXISTING);
            try (LsmStore opened = LsmStore.open(new RealDisk(mine), LsmStore.Options.defaults())) {
                throw new AssertionError("opened with a foreign " + table + ": a001 reads as " + s(opened.get(b("a001"))));
            } catch (IOException expected) {
                Check.isTrue(expected.getMessage().contains(table), "names the table: " + expected.getMessage());
            }
        }
    }

    /**
     * Table file names were formatted in the JVM's default locale, which comes from LANG, and under ar_EG or fa_IR
     * "%06d" writes Arabic or Persian digits. So a store named its tables by how the node happened to be started: one
     * restarted under the other locale looked for sst-000001.sst by another name and refused to open with "missing
     * table file", and its file names held digits no tool expects.
     */
    @Test
    public void tableFileNamesDoNotDependOnTheLocale() throws IOException {
        Path dir = Files.createTempDirectory("lsm");
        java.util.Locale before = java.util.Locale.getDefault();
        try {
            java.util.Locale.setDefault(java.util.Locale.ROOT);
            try (LsmStore store = LsmStore.open(new RealDisk(dir), LsmStore.Options.tiny())) {
                store.put(b("a"), b("1"));
                store.flush();
            }
            java.util.Locale.setDefault(java.util.Locale.forLanguageTag("ar-EG"));
            try (LsmStore store = LsmStore.open(new RealDisk(dir), LsmStore.Options.tiny())) {
                Check.equal("1", s(store.get(b("a"))), "a table written in the root locale, read in ar-EG");
                store.put(b("b"), b("2"));
                store.flush();
            }
            for (String name : new RealDisk(dir).list())
                Check.isTrue(name.chars().allMatch(c -> c < 128), "file name in ASCII: " + name);
            java.util.Locale.setDefault(java.util.Locale.ROOT);
            try (LsmStore store = LsmStore.open(new RealDisk(dir), LsmStore.Options.tiny())) {
                Check.equal("2", s(store.get(b("b"))), "a table written in ar-EG, read in the root locale");
            }
        } finally {
            java.util.Locale.setDefault(before);
        }
    }

    /**
     * A compaction commits its manifest and only then deletes the tables it replaced, so a node killed in between
     * leaves those files behind, named by ids below nextFileId that no flush will ever reuse. A flush or compaction
     * killed before its commit leaves a table no manifest names, and an atomic write killed before its rename leaves
     * MANIFEST.tmp. All of it is deleted on open; with that removed every test still passed, while each such crash
     * kept its dead tables on disk for good.
     */
    @Test
    public void filesLeftBehindByACrashAreDeletedOnOpen() throws IOException {
        Path dir = Files.createTempDirectory("lsm");
        byte[] replaced;
        long next;
        try (LsmStore store = LsmStore.open(new RealDisk(dir), LsmStore.Options.tiny())) {
            store.put(b("a"), b("1"));
            store.flush();
            replaced = Files.readAllBytes(dir.resolve(SsTable.Meta.fileName(1)));
            for (int round = 0; round < 3; round++) { // level 0 reaches its trigger and table 1 is compacted away
                store.put(b("k" + round), b("v" + round));
                store.flush();
            }
            next = Manifest.load(new RealDisk(dir)).nextFileId();
        }
        Check.isTrue(!Files.exists(dir.resolve(SsTable.Meta.fileName(1))), "table 1 was replaced by a compaction");
        Files.write(dir.resolve(SsTable.Meta.fileName(1)), replaced); // killed after the commit, before the delete
        Files.write(dir.resolve(SsTable.Meta.fileName(next)), replaced); // killed before a flush committed
        Files.write(dir.resolve(Manifest.FILE + ".tmp"), b("half written")); // killed before the rename

        try (LsmStore store = LsmStore.open(new RealDisk(dir), LsmStore.Options.tiny())) {
            List<String> live = new ArrayList<>();
            for (SsTable.Meta m : Manifest.load(new RealDisk(dir)).tables()) live.add(m.fileName());
            live.add(Manifest.FILE);
            live.sort(null);
            Check.equal(live, new RealDisk(dir).list(), "only the manifest and the tables it names are left");
            Check.equal("1", s(store.get(b("a"))), "a, from the table that replaced table 1");
            Check.equal("v2", s(store.get(b("k2"))), "k2");
        }
    }
}
