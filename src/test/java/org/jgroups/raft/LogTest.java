package org.jgroups.raft;

import static org.assertj.core.api.Assertions.assertThat;

import org.jgroups.Address;
import org.jgroups.Global;
import org.jgroups.protocols.raft.FileBasedLog;
import org.jgroups.protocols.raft.InMemoryLog;
import org.jgroups.protocols.raft.Log;
import org.jgroups.protocols.raft.LogEntries;
import org.jgroups.protocols.raft.LogEntry;
import org.jgroups.raft.util.LogCache;
import org.jgroups.util.Util;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import java.util.stream.Stream;

import org.assertj.core.api.SoftAssertions;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * Tests all {@link org.jgroups.protocols.raft.Log} implementations for correctness
 * @author Bela Ban
 * @since  0.1
 */
@Test(groups=Global.FUNCTIONAL,singleThreaded=true,dataProvider="logProvider")
public class LogTest {
    protected Log log;
    protected static final String filename="LogTest.log";


    @DataProvider static Object[][] logProvider() {
        return new Object[][] {
          {new InMemoryLog().useFsync(true)},
          {new FileBasedLog().useFsync(true)},
          // TODO The LogCache's constructor calls methods on the underlying log without calling init(..) first,
          // which won't work with Log impls that expect proper lifecycle contract.
          {new LogCache(new InMemoryLog().useFsync(true), 512)}
        };
    }

    /**
     * Creates a new instance per call, the way a restarting node does. {@link LogCache} is left out since it wraps
     * one of these.
     */
    @DataProvider static Object[][] logFactoryProvider() {
        return new Object[][] {
          {(Supplier<Log>) InMemoryLog::new},
          {(Supplier<Log>) FileBasedLog::new}
        };
    }

    @AfterMethod protected void destroy() throws Exception {
        if(log != null) {
            log.close();
            log=null;
            delete();
        }
    }

    private static void delete() throws IOException {
        InMemoryLog.logs.remove(filename);
        Path dir = Path.of(filename);
        if (!Files.exists(dir))
            return;

        try (Stream<Path> walk = Files.walk(dir)) {
            walk.sorted(Comparator.reverseOrder())
                    .forEach(p -> {
                        try {
                            Files.delete(p);
                        } catch (IOException ignored) { }
                    });
        }
    }


    public void testFields(Log log) throws Exception {
        Address addr=Util.createRandomAddress("A");
        this.log=log;
        log.init(filename, null);
        log.currentTerm(22);
        long current_term=log.currentTerm();
        assertThat(current_term).isEqualTo(22);

        log.votedFor(addr);
        Address voted_for=log.votedFor();
        assertThat(voted_for).isEqualTo(addr);

        log.close();
        log.init(filename, null);
        current_term=log.currentTerm();
        assertThat(current_term).isEqualTo(22);
        voted_for=log.votedFor();
        assertThat(voted_for).isEqualTo(addr);
    }


    public void testNewLog(Log log) throws Exception {
        this.log=log;
        log.init(filename, null);
        assertIndices(0, 0, 0, 0);
        assertThat(log.votedFor()).isNull();
    }

    public void testMetadataInAReopenedLog(Log log) throws Exception {
        this.log=log;
        log.init(filename, null);
        byte[] buf=new byte[10];
        append(log, 1, buf, 1,1,1, 4,4, 5,5, 6,6,6);
        log.commitIndex(10);
        log.votedFor(Util.createRandomAddress("A"));
        log.close();
        log.init(filename, null);
        assertIndices(0, 10, 10, 0);
        assertThat(log.votedFor().toString()).isEqualTo(Util.createRandomAddress("A").toString());
    }

    public void testAppendOnLeader(Log log) throws Exception {
        this.log=log;
        log.init(filename, null);
        byte[] buf=new byte[10];
        LogEntries entries=LogEntries.create(new LogEntry(5, buf), new LogEntry(5, buf));
        log.append(1, entries);
        assertIndices(0, 2, 0, 0);
    }

    public void testAppendMultipleEntries(Log log) throws Exception {
        this.log=log;
        log.init(filename, null);
        byte[] buf=new byte[10];
        LogEntries le=new LogEntries().add(new LogEntry(1, buf), new LogEntry(1, buf), new LogEntry(3, buf));
        log.append(1, le);
        assertIndices(0,3,0,0);

        le.clear();
        for(int i=0; i < 30; i++)
            le.add(new LogEntry(Math.max(3,i/2), buf));
        log.append(4, le);
        assertIndices(0, 33, 0, 0);
    }

    public void testAppendMultipleEntriesOneByOne(Log log) throws Exception {
        this.log=log;
        log.init(filename, null);
        byte[] buf=new byte[10];
        LogEntries le=new LogEntries();
        for(int i=0; i < 30; i++)
            le.add(new LogEntry(i+1, buf));
        log.append(1, le);
        assertIndices(0,30,0,0);
    }

    public void testDeleteEntriesInTheMiddle(Log log) throws Exception {
        this.log = log;
        log.init(filename, null);
        byte[] buf=new byte[10];
        append(log, 1, buf, 1,1,1, 2,2,2, 3,3,3,3,3);
        log.commitIndex(5);

        log.deleteAllEntriesStartingFrom(6);
        assertIndices(0,5,5,0);

        for(int i=1; i <= 5; i++)
            assertThat(log.get(i)).isNotNull();
        for(int i=6; i <= 11; i++)
            assertThat(log.get(i)).isNull();

    }

    public void testDeleteEntriesFromFirst(Log log) throws Exception {
        this.log = log;
        log.init(filename, null);
        byte[] buf=new byte[10];
        append(log, 1,  buf, 1,1,1, 2,2,2, 3,3,3,3,3);
        // RAFT does not allow rollback
        // log.commitIndex(11);

        log.deleteAllEntriesStartingFrom(1);
        assertIndices(0,0,0,0);
        for(int i=1; i <= 11; i++)
            assertThat(log.get(i)).isNull();
    }

    public void testDeleteEntriesFromLast(Log log) throws Exception {
        this.log = log;
        log.init(filename, null);
        byte[] buf=new byte[10];
        append(log, 1, buf, 1, 1, 1, 2, 2, 2, 3, 3, 3, 3, 3);
        log.commitIndex(10);

        log.deleteAllEntriesStartingFrom(11);
        assertIndices(0, 10, 10, 0);
        for(int i=1; i <= 10; i++)
            assertThat(log.get(i)).isNotNull();
        assertThat(log.get(11)).isNull();
    }

    public void testTruncateInTheMiddle(Log log) throws Exception {
        this.log = log;
        log.init(filename, null);
        byte[] buf=new byte[10];
        append(log, 1, buf, 1, 1, 1, 2, 2, 2, 3, 3, 3, 3, 3);
        log.commitIndex(11);

        log.truncate(6);
        assertIndices(6, 11, 11, 0);
        for(int i=1; i <= 5; i++)
            assertThat(log.get(i)).isNull();
        for(int i=6; i <= 11; i++)
            assertThat(log.get(i)).isNotNull();
    }

    public void testTruncateFirst(Log log) throws Exception {
        this.log = log;
        log.init(filename, null);
        byte[] buf=new byte[10];
        append(log, 1, buf, 1, 1, 1, 2, 2, 2, 3, 3, 3, 3, 3);
        log.commitIndex(11);

        log.truncate(1);
        assertIndices(1, 11, 11, 0);
        assertThat(log.get(1)).isNotNull();
    }

    public void testTruncateLast(Log log) throws Exception {
        this.log = log;
        log.init(filename, null);
        byte[] buf=new byte[10];
        append(log, 1, buf, 1, 1, 1, 2, 2, 2, 3, 3, 3, 3, 3);
        log.commitIndex(11);

        log.truncate(11);
        assertIndices(11, 11, 11, 0);
        for(int i=1; i <= 10; i++)
            assertThat(log.get(i)).isNull();
        assertThat(log.get(11)).isNotNull();
    }

    /**
     * A truncation with nothing committed removes nothing, and the log must stay usable. A node reaches this by taking
     * a snapshot before its first entry is committed.
     */
    public void testTruncateNothingCommittedKeepsLogUsable(Log log) throws Exception {
        this.log=log;
        log.init(filename, null);
        appendIndexed(log, 1, 3, 1);
        assertThat(log.commitIndex()).isZero();

        log.truncate(0);
        appendIndexed(log, 4, 4, 1);

        assertThat(log.lastAppended()).isEqualTo(4);
        for(int i=1; i <= 4; i++)
            assertIndexedEntry(log.get(i), i, 1);
    }

    /**
     * A node that restarts creates a new log instance each time, and every restart must load the latest metadata.
     */
    @Test(dataProvider = "logFactoryProvider")
    public void testMetadataSurvivesRepeatedRestarts(Supplier<Log> factory) throws Exception {
        Address voted = Util.createRandomAddress("A");
        byte[] buf = new byte[10];

        this.log = factory.get();
        log.init(filename, null);
        append(log, 1, buf, 1);
        log.currentTerm(1);
        log.close();

        // First restart: progress made by the new instance.
        this.log = factory.get();
        log.init(filename, null);
        append(log, 2, buf, 2, 3);
        log.commitIndex(3);
        log.currentTerm(3);
        log.votedFor(voted);
        log.close();

        // Second restart: must see what the previous instance wrote, not what the first one had.
        this.log = factory.get();
        log.init(filename, null);
        assertThat(log.currentTerm()).isEqualTo(3);
        assertThat(log.lastAppended()).isEqualTo(3);
        assertThat(log.commitIndex()).isEqualTo(3);
        assertThat(log.votedFor().toString()).isEqualTo(voted.toString());
    }

    /**
     * A snapshot replaces the truncated entries, so a restarted log without it could not restore that state.
     */
    @Test(dataProvider = "logFactoryProvider")
    public void testSnapshotSurvivesRestart(Supplier<Log> factory) throws Exception {
        byte[] snapshot = {1, 2, 3, 4};
        byte[] buf = new byte[10];

        this.log = factory.get();
        log.init(filename, null);
        append(log, 1, buf, 1, 1, 1);
        log.commitIndex(3);
        log.setSnapshot(new ByteArrayInputStream(snapshot));
        log.truncate(3);
        log.close();

        this.log = factory.get();
        log.init(filename, null);
        assertThat(log.firstAppended()).isEqualTo(3);
        try (InputStream in = log.getSnapshot()) {
            assertThat(in)
                    .as("Snapshot after restart")
                    .isNotNull();
            assertThat(in.readAllBytes()).isEqualTo(snapshot);
        }
    }

    public void testTruncateAndReopen(Log log) throws Exception {
        this.log = log;
        log.init(filename, null);
        byte[] buf=new byte[10];
        append(log, 1, buf, 1, 1, 1, 2, 2);
        log.commitIndex(5);

        log.truncate(4);
        log.close();
        log.init(filename, null);
        assertThat(log.firstAppended()).isEqualTo(4);
        assertThat(log.lastAppended()).isEqualTo(5);
        for(int i=1; i <= 3; i++)
            assertThat(log.get(i)).isNull();
        for(int i=4; i <= 5; i++)
            assertThat(log.get(i)).isNotNull();
    }


    public void testTruncateAtCommitIndexAndReopen(Log log) throws Exception {
        this.log = log;
        log.init(filename, null);
        byte[] buf=new byte[10];
        append(log, 1, buf, 1, 1, 1, 2, 2,2,2,3,4,5);
        long last_appended=log.lastAppended();
        log.commitIndex(last_appended);
        log.truncate(log.commitIndex());
        log.close();
        log.init(filename, null);
        assertThat(log.firstAppended()).isEqualTo(10);
        assertThat(log.lastAppended()).isEqualTo(10);
        assertThat(log.commitIndex()).isEqualTo(10);
        SoftAssertions.assertSoftly(softly -> {
            for(int i=1; i < 10; i++) {
                try {
                    softly.assertThat(log.get(i)).isNull();
                } catch (IOException e) {
                    softly.fail(e);
                }
            }
        });
        assertThat(log.get(10)).isNotNull();
    }

    public void testTruncateTwice(Log log) throws Exception {
        this.log=log;
        log.init(filename, null);
        byte[] buf=new byte[10];
        LogEntries le=new LogEntries();
        for(int i=1; i <= 10; i++)
            le.add(new LogEntry(5, buf));
        log.append(1, le);
        log.commitIndex(6);
        log.truncate(4);
        assertThat(log.commitIndex()).isEqualTo(6);
        assertThat(log.firstAppended()).isEqualTo(4);

        log.commitIndex(10);
        log.truncate(8);
        assertThat(log.commitIndex()).isEqualTo(10);
        assertThat(log.firstAppended()).isEqualTo(8);
    }

    public void testTruncateOnlyCommitted(Log log) throws Exception {
        this.log=log;
        log.init(filename, null);
        byte[] buf=new byte[10];
        LogEntries le=new LogEntries();
        for(int i=1; i <= 10; i++)
            le.add(new LogEntry(5, buf));
        log.append(1, le);

        log.commitIndex(5);
        log.truncate(10);
        assertThat(log.commitIndex()).isEqualTo(5);
        assertThat(log.firstAppended()).isEqualTo(5);
    }

    public void testReinitializeTo(Log log) throws Exception {
        this.log=log;
        log.init(filename, null);
        byte[] buf=new byte[10];
        LogEntries le=new LogEntries();
        for(int i=1; i <= 10; i++)
            le.add(new LogEntry(5, buf));
        log.append(1, le);
        assertIndices(0, 10, 0, 0);
        log.reinitializeTo(5, new LogEntry(10, null));
        assertIndices(5, 5, 5, 0);
        assertThat(log.size()).isEqualTo(1);
        long last=log.append(6, LogEntries.create(new LogEntry(15, null)));
        assertThat(last).isEqualTo(6);
        assertThat(log.size()).isEqualTo(2);
        assertIndices(5,6,5,0);
    }

    /**
     * Log operations keep a term that is newer than the terms of the entries.
     *
     * <p>
     * A follower moves to a new term before it receives entries from older terms.
     * </p>
     *
     * @param log the log under test.
     * @throws Exception if the log fails.
     */
    public void testOperationsKeepTerm(Log log) throws Exception {
        this.log=log;
        log.init(filename, null);
        log.currentTerm(25);
        byte[] buf=new byte[10];

        append(log, 1, buf, 20, 20, 20, 20);
        assertThat(log.currentTerm()).as("Appending entries keeps the term").isEqualTo(25);

        log.deleteAllEntriesStartingFrom(3);
        assertThat(log.currentTerm()).as("Deleting entries keeps the term").isEqualTo(25);

        log.reinitializeTo(5, new LogEntry(20, null));
        assertThat(log.currentTerm()).as("Installing a snapshot keeps the term").isEqualTo(25);
    }

    public void testAppendAfterReinitializePastLastAppended(Log log) throws Exception {
        this.log=log;
        log.init(filename, null);
        appendIndexed(log, 1, 5, 1);

        // A follower behind the leader installs a snapshot past the end of its log.
        log.reinitializeTo(20, new LogEntry(3, null));
        appendIndexed(log, 21, 21, 4);

        assertIndexedEntry(log.get(21), 21, 4);
    }

    public void testReinitializeStoresSnapshotEntry(Log log) throws Exception {
        this.log=log;
        log.init(filename, null);
        appendIndexed(log, 1, 5, 1);

        log.reinitializeTo(20, new LogEntry(3, null));

        // The leader reads the term at its last index to fill prevLogTerm, even right after installing a snapshot.
        LogEntry entry=log.get(20);
        assertThat(entry).isNotNull();
        assertThat(entry.term()).isEqualTo(3);
    }

    public void testTruncateAfterReinitializePastLastAppended(Log log) throws Exception {
        this.log=log;
        log.init(filename, null);
        appendIndexed(log, 1, 5, 1);
        log.reinitializeTo(20, new LogEntry(3, null));
        appendIndexed(log, 21, 25, 4);
        log.commitIndex(25);

        log.truncate(23);

        List<Long> indexes=new ArrayList<>();
        log.forEach((entry, index) -> indexes.add(index));
        assertThat(indexes).containsExactly(23L, 24L, 25L);
        assertThat(log.firstAppended()).isEqualTo(23);
    }

    public void testAppendAfterReinitializeWithinLog(Log log) throws Exception {
        this.log=log;
        log.init(filename, null);
        appendIndexed(log, 1, 10, 1);

        // The snapshot covers part of the log, the follower discards everything after it.
        log.reinitializeTo(5, new LogEntry(3, null));
        appendIndexed(log, 6, 6, 4);

        assertIndexedEntry(log.get(6), 6, 4);
    }

    /**
     * A snapshot that ends with an entry the log already holds keeps the entries after it.
     *
     * @param log the log under test.
     * @throws Exception if the log fails.
     */
    public void testReinitializeKeepsMatchingLog(Log log) throws Exception {
        this.log=log;
        log.init(filename, null);
        appendIndexed(log, 1, 10, 1);

        // Entry 5 has term 1, the same as the snapshot's last entry.
        log.reinitializeTo(5, new LogEntry(1, null));

        assertThat(log.firstAppended()).isEqualTo(5);
        assertThat(log.commitIndex()).isEqualTo(5);
        assertThat(log.lastAppended()).isEqualTo(10);
        assertIndexedEntry(log.get(8), 8, 1);

        appendIndexed(log, 11, 11, 1);
        assertIndexedEntry(log.get(11), 11, 1);
    }

    public void testGetPastLastAppendedAfterTruncate(Log log) throws Exception {
        this.log=log;
        log.init(filename, null);
        appendIndexed(log, 1, 10, 1);
        log.commitIndex(10);
        log.truncate(5);

        assertThat(log.get(11)).isNull();
    }

    /**
     * Appends one entry per index in {@code [from, to]}, each holding its own index as data, so a read from the wrong
     * position is visible.
     */
    private static void appendIndexed(Log log, int from, int to, long term) throws Exception {
        LogEntries le=new LogEntries();
        for(int i=from; i <= to; i++)
            le.add(new LogEntry(term, new byte[]{(byte)i}));
        log.append(from, le);
    }

    private static void assertIndexedEntry(LogEntry entry, int index, long term) {
        assertThat(entry).isNotNull();
        assertThat(entry.term()).isEqualTo(term);
        assertThat(entry.command()[entry.offset()]).isEqualTo((byte)index);
    }


    public void testForEach(Log log) throws Exception {
        this.log=log;
        log.init(filename, null);
        byte[] buf=new byte[10];
        LogEntries le=new LogEntries();
        for(int i=1; i <= 10; i++)
            le.add(new LogEntry(i, buf));
        log.append(1, le);
        log.commitIndex(8);

        final AtomicInteger cnt=new AtomicInteger(0);
        log.forEach((entry,index) -> cnt.incrementAndGet());
        assertThat(cnt.get()).isEqualTo(10);

        cnt.set(0);
        log.truncate(8);

        append(log, 11, buf, 6,6,6, 7,7,7, 8,8,8,8);
        log.forEach((entry,index) -> cnt.incrementAndGet());
        assertThat(cnt.get()).isEqualTo(13);

        cnt.set(0);
        log.forEach((entry,index) -> cnt.incrementAndGet(), 0, 25);
        assertThat(cnt.get()).isEqualTo(13);
    }

    public void testSize(Log log) throws Exception {
        this.log=log;
        log.init(filename, null);
        byte[] buf=new byte[10];
        assertThat(log.size()).isEqualTo(0);
        LogEntries le=new LogEntries();
        le.add(new LogEntry(5, buf));
        log.append(1, le);

        assertThat(log.size()).isEqualTo(1);
        le.clear().add(new LogEntry(5, buf));
        log.append(2, le);
        assertThat(log.size()).isEqualTo(2);

        le.clear();
        for(int i=3; i <= 8; i++)
            le.add(new LogEntry(5, buf));
        log.append(3, le);
        assertThat(log.size()).isEqualTo(8);
        log.commitIndex(3);
        log.truncate(3); // excluding 3
        assertThat(log.size()).isEqualTo(6);
    }

    public void testSizeInBytes(Log log) throws Exception {
        this.log=log;
        log.init(filename, null);
        assertThat(log.sizeInBytes()).isEqualTo(0);
        byte[] buf=new byte[50];
        final int NUM=100;
        LogEntries le=new LogEntries();
        for(int i=0; i < NUM; i++)
            le.add(new LogEntry(1, buf));
        long last=log.append(1, le);
        assertThat(last).isEqualTo(NUM);
        long size_in_bytes=log.sizeInBytes();
        assertThat(size_in_bytes).isGreaterThanOrEqualTo(buf.length * NUM);
    }

    public void testInternalCommand(Log log) throws Exception {
        this.log=log;
        log.init(filename, null);
        assertThat(log.sizeInBytes()).isEqualTo(0);
        byte[] buf=new byte[10];
        LogEntries entries = new LogEntries();

        for (int i = 1; i<=10; i++) {
            LogEntry entry = new LogEntry(i, buf);
            entries.add(entry.internal((i & 1) == 0));
        }

        long last = log.append(1, entries);
        assertThat(last).isEqualTo(entries.size());

        SoftAssertions.assertSoftly(softly -> {
            try {
                log.forEach((e, l) -> {
                    softly.assertThat(e.internal())
                            .withFailMessage("Entry not internal anymore")
                            .isEqualTo(((l & 1) == 0));
                });
            } catch (IOException e) {
                softly.fail(e);
            }
        });
    }


    protected static void append(final Log log, int start_index, final byte[] buf, int... terms) throws Exception {
        LogEntries le=new LogEntries();
        for(int term: terms)
            le.add(new LogEntry(term, buf));
        log.append(start_index, le);
    }

    protected void assertIndices(int first_applied, int last_applied, int commit_index, int current_term) {
        SoftAssertions.assertSoftly(softly -> {
            softly.assertThat(log.firstAppended()).as("Incorrect first appended").isEqualTo(first_applied);
            softly.assertThat(log.lastAppended()).as("Incorrect last appended").isEqualTo(last_applied);
            softly.assertThat(log.commitIndex()).as("Incorrect commit index").isEqualTo(commit_index);
            // Log operations keep the term set with currentTerm(long), whatever the term of the entries.
            softly.assertThat(log.currentTerm()).as("Incorrect current term").isEqualTo(current_term);
        });
    }

}
