package org.jgroups.protocols.raft.internal.snapshot;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.AssertionsForClassTypes.assertThatThrownBy;
import static org.assertj.core.api.AssertionsForInterfaceTypes.assertThat;

import org.jgroups.Address;
import org.jgroups.Global;
import org.jgroups.protocols.raft.FileBasedLog;
import org.jgroups.protocols.raft.InMemoryLog;
import org.jgroups.protocols.raft.Log;
import org.jgroups.protocols.raft.LogEntries;
import org.jgroups.protocols.raft.LogEntry;
import org.jgroups.protocols.raft.PersistentState;
import org.jgroups.protocols.raft.internal.RaftEventLoop;
import org.jgroups.protocols.raft.internal.snapshot.messages.SnapshotChunkRequest;
import org.jgroups.protocols.raft.internal.snapshot.messages.SnapshotChunkResponse;
import org.jgroups.protocols.raft.internal.snapshot.messages.SnapshotMetadataRequest;
import org.jgroups.raft.AsyncSnapshot;
import org.jgroups.raft.SnapshotHandle;
import org.jgroups.raft.util.TimeService;
import org.jgroups.util.ByteArrayDataOutputStream;
import org.jgroups.util.Util;

import java.io.BufferedInputStream;
import java.io.ByteArrayInputStream;
import java.io.DataInput;
import java.io.DataInputStream;
import java.io.DataOutput;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Stream;

import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@Test(groups = Global.FUNCTIONAL, singleThreaded = true)
public class AsynchronousSnapshotManagerTest {

    private static final String LOG_NAME = "asm-test-log";
    private static final List<String> MEMBERS = List.of("A", "B", "C");

    private InMemoryLog log;
    private PersistentState persistentState;
    private DefaultSnapshotMetrics metrics;
    private ExecutorService backgroundExecutor;
    private ExecutorService eventLoopExecutor;
    private Path tempDir;

    @BeforeMethod
    protected void setup() throws Exception {
        log = new InMemoryLog();
        log.init(LOG_NAME, null);
        persistentState = new PersistentState();
        persistentState.setMembers(MEMBERS);
        metrics = new DefaultSnapshotMetrics(TimeService.create(false));
        backgroundExecutor = Executors.newSingleThreadExecutor();
        eventLoopExecutor = Executors.newSingleThreadExecutor();
        tempDir = Files.createTempDirectory("asm-test");
    }

    @AfterMethod
    protected void cleanup() throws Exception {
        backgroundExecutor.shutdownNow();
        eventLoopExecutor.shutdownNow();
        backgroundExecutor.awaitTermination(5, SECONDS);
        eventLoopExecutor.awaitTermination(5, SECONDS);
        InMemoryLog.logs.remove(LOG_NAME);
        if (tempDir != null && Files.exists(tempDir)) {
            try (Stream<Path> walk = Files.walk(tempDir)) {
                walk.sorted(Comparator.reverseOrder())
                        .map(Path::toFile)
                        .forEach(File::delete);
            }
        }
    }

    public void testCreate() throws Exception {
        TestSnapshotHandle handle = new TestSnapshotHandle(42);
        TestAsyncSnapshot asyncSnapshot = new TestAsyncSnapshot(0);
        asyncSnapshot.nextHandle = handle;

        AsynchronousSnapshotManager manager = createManager(asyncSnapshot, createEventLoop());

        AtomicBoolean actionCalled = new AtomicBoolean();
        manager.create(5, idx -> {
            assertThat(idx).isEqualTo(5);
            actionCalled.set(true);
        });

        assertThat(handle.awaitRelease(5, SECONDS)).isTrue();

        assertThat(actionCalled.get()).isTrue();
        assertThat(metrics.numSnapshots()).isEqualTo(1);

        try (InputStream snapshot = log.getSnapshot()) {
            assertThat(snapshot).isNotNull();

            DataInput in = new DataInputStream(new BufferedInputStream(snapshot));
            PersistentState restored = new PersistentState();
            SnapshotPreamble.readFrom(in, restored, log);
            assertThat(restored.getMembers()).containsExactlyInAnyOrderElementsOf(MEMBERS);
            assertThat(in.readInt()).isEqualTo(42);
        }
    }

    public void testCreateSkipsWhenInProgress() throws Exception {
        CountDownLatch writeGate = new CountDownLatch(1);
        TestSnapshotHandle handle = new TestSnapshotHandle(42, writeGate);
        TestAsyncSnapshot asyncSnapshot = new TestAsyncSnapshot(0);
        asyncSnapshot.nextHandle = handle;

        AsynchronousSnapshotManager manager = createManager(asyncSnapshot, createEventLoop());

        // We call create for the first snapshot and let it idle asynchronously while writing.
        manager.create(5, idx -> {});

        assertThat(handle.awaitWriteStarted(5, SECONDS)).isTrue();

        // Submitting a second snapshot will return immediatelly, since it is still in progress.
        manager.create(10, idx -> {});

        // Release the first snapshot to complete.
        writeGate.countDown();
        assertThat(handle.awaitRelease(5, SECONDS)).isTrue();

        // Only one snapshot was taken
        assertThat(asyncSnapshot.prepareCallCount.get()).isEqualTo(1);
        assertThat(metrics.numSnapshots()).isEqualTo(1);

        // Submit another snapshot that should proceed normally
        TestSnapshotHandle secondHandle = new TestSnapshotHandle(99);
        asyncSnapshot.nextHandle = secondHandle;
        manager.create(15, idx -> {});
        assertThat(secondHandle.awaitRelease(5, SECONDS)).isTrue();

        assertThat(asyncSnapshot.prepareCallCount.get()).isEqualTo(2);
        assertThat(metrics.numSnapshots()).isEqualTo(2);
    }

    public void testCreateDiscardedWhenSnapshotInstalledMeanwhile() throws Exception {
        assertCreateDiscardedWhenSnapshotInstalledMeanwhile(log);
    }

    public void testCreateWithStagedCapabilityDiscardedWhenSnapshotInstalledMeanwhile() throws Exception {
        try (FileBasedLog fileLog = createFileBasedLog()) {
            assertCreateDiscardedWhenSnapshotInstalledMeanwhile(fileLog);
        }
    }

    /**
     * A follower creates its own snapshot at index 5 and, before it finishes, installs the leader's snapshot at
     * index 20. The installed snapshot must survive.
     */
    private void assertCreateDiscardedWhenSnapshotInstalledMeanwhile(Log target) throws Exception {
        CountDownLatch writeGate = new CountDownLatch(1);
        TestSnapshotHandle handle = new TestSnapshotHandle(42, writeGate);
        TestAsyncSnapshot asyncSnapshot = new TestAsyncSnapshot(0);
        asyncSnapshot.nextHandle = handle;

        AsynchronousSnapshotManager manager = new AsynchronousSnapshotManager(
                createEventLoop(), asyncSnapshot, persistentState, target, noOpSender(), metrics,
                tempDir, 256 * 1024, 16);

        // The follower starts its own snapshot at commit index 5, which idles while writing.
        AtomicBoolean actionCalled = new AtomicBoolean();
        CompletionStage<Void> created = manager.create(5, idx -> actionCalled.set(true));
        assertThat(handle.awaitWriteStarted(5, SECONDS)).isTrue();

        // Meanwhile, it installs the leader's snapshot at index 20.
        ByteBuffer snapshotData = createSnapshotBuffer(persistentState, 77);
        byte[] raw = new byte[snapshotData.remaining()];
        snapshotData.get(raw);
        Address leader = Util.createRandomAddress("leader");
        manager.install(ByteBuffer.allocate(0),
                new SnapshotMetadataRequest(leader, 1, 2, 20, raw.length), (idx, t) -> {});
        manager.install(ByteBuffer.wrap(raw),
                new SnapshotChunkResponse(1, 20, 0, true), (idx, t) -> {});

        // The follower's own snapshot finishes after the install.
        writeGate.countDown();
        assertThat(handle.awaitRelease(5, SECONDS)).isTrue();
        assertThat(created)
                .as("A discarded snapshot still completes for the caller waiting on it")
                .succeedsWithin(5, SECONDS);

        // The older snapshot must not replace the installed one, nor truncate the log behind it.
        assertThat(actionCalled.get()).isFalse();
        assertThat(target.firstAppended()).isEqualTo(20);
        try (InputStream snapshot = target.getSnapshot()) {
            assertThat(snapshot).isNotNull();

            DataInput in = new DataInputStream(new BufferedInputStream(snapshot));
            SnapshotPreamble.readFrom(in, new PersistentState(), target);
            assertThat(in.readInt()).isEqualTo(77);
        }
    }

    public void testCreatePrepareSnapshotFailure() {
        TestAsyncSnapshot asyncSnapshot = new TestAsyncSnapshot(0);
        asyncSnapshot.prepareThrows = true;

        AsynchronousSnapshotManager manager = createManager(asyncSnapshot, createEventLoop());

        assertThatThrownBy(() -> manager.create(1, idx -> {}))
                .isInstanceOf(IOException.class);

        assertThat(metrics.numSnapshots()).isZero();
        assertThat(metrics.numFailedSnapshotsTaken()).isEqualTo(1);
    }

    public void testCreateWriteToFailure() throws Exception {
        TestSnapshotHandle handle = new TestSnapshotHandle(42);
        handle.writeThrows = true;
        TestAsyncSnapshot asyncSnapshot = new TestAsyncSnapshot(0);
        asyncSnapshot.nextHandle = handle;

        AsynchronousSnapshotManager manager = createManager(asyncSnapshot, createEventLoop());

        CompletionStage<Void> created = manager.create(5, idx -> {});

        assertThat(handle.awaitRelease(5, SECONDS)).isTrue();
        // failsWithin also passes on a timeout.
        // The exception type catches a snapshot that never finishes.
        assertThat(created)
                .as("The failed write reaches the caller waiting on the snapshot")
                .failsWithin(5, SECONDS)
                .withThrowableOfType(ExecutionException.class);

        assertThat(handle.released.get()).isTrue();
        assertThat(metrics.numSnapshots()).isZero();
        assertThat(metrics.numFailedSnapshotsTaken()).isEqualTo(1);
        assertThat(log.getSnapshot()).isNull();
    }

    public void testCreateExecutorRejection() {
        TestSnapshotHandle handle = new TestSnapshotHandle(42);
        TestAsyncSnapshot asyncSnapshot = new TestAsyncSnapshot(0);
        asyncSnapshot.nextHandle = handle;

        ExecutorService rejected = Executors.newSingleThreadExecutor();
        rejected.shutdownNow();

        AsynchronousSnapshotManager manager = createManager(asyncSnapshot, createEventLoop(rejected));

        assertThatThrownBy(() -> manager.create(5, idx -> {}))
                .isInstanceOf(RejectedExecutionException.class);

        assertThat(handle.released.get()).isTrue();
        assertThat(metrics.numFailedSnapshotsTaken()).isEqualTo(1);
    }

    public void testChunkedInstall() throws Exception {
        ByteBuffer snapshotData = createSnapshotBuffer(persistentState, 42);
        byte[] raw = new byte[snapshotData.remaining()];
        snapshotData.get(raw);

        Address leader = Util.createRandomAddress("leader");
        TestAsyncSnapshot target = new TestAsyncSnapshot(0);
        PersistentState targetState = new PersistentState();
        int testChunkSize = 16;

        CapturingSnapshotSender capturingSender = new CapturingSnapshotSender();
        AsynchronousSnapshotManager manager = new AsynchronousSnapshotManager(
                createEventLoop(), target, targetState, log, capturingSender, metrics,
                tempDir, testChunkSize, 16);

        long term = 1;
        long lastIndex = 5;
        long lastTerm = 2;

        manager.install(ByteBuffer.allocate(0),
                new SnapshotMetadataRequest(leader, term, lastTerm, lastIndex, raw.length), (idx, t) -> {});

        assertThat(capturingSender.chunkRequestCount.get()).isEqualTo(1);

        int totalChunks = (int) Math.ceil((double) raw.length / testChunkSize);
        for (int i = 0; i < totalChunks; i++) {
            int offset = i * testChunkSize;
            int len = Math.min(testChunkSize, raw.length - offset);
            boolean last = (i == totalChunks - 1);

            ByteBuffer chunk = ByteBuffer.wrap(raw, offset, len);
            manager.install(chunk,
                    new SnapshotChunkResponse(term, lastIndex, offset, last), (idx, t) -> {});
        }

        assertThat(target.counter).isEqualTo(42);
        assertThat(targetState.getMembers()).containsExactlyInAnyOrderElementsOf(MEMBERS);

        assertThat(log.firstAppended()).isEqualTo(lastIndex);
        assertThat(log.lastAppended()).isEqualTo(lastIndex);
        assertThat(log.commitIndex()).isEqualTo(lastIndex);

        assertThat(log.getSnapshot()).isNotNull();
        assertThat(metrics.numSnapshotsReceived()).isEqualTo(1);
        assertThat(metrics.numChunksReceived()).isEqualTo(totalChunks);
        assertThat(metrics.numBytesReceived()).isEqualTo(raw.length);
    }

    public void testChunkedInstallSingleChunk() throws Exception {
        ByteBuffer snapshotData = createSnapshotBuffer(persistentState, 99);
        byte[] raw = new byte[snapshotData.remaining()];
        snapshotData.get(raw);

        Address leader = Util.createRandomAddress("leader");
        TestAsyncSnapshot target = new TestAsyncSnapshot(0);
        PersistentState targetState = new PersistentState();

        AsynchronousSnapshotManager manager = new AsynchronousSnapshotManager(
                createEventLoop(), target, targetState, log, noOpSender(), metrics,
                tempDir, raw.length + 1, 1);

        long term = 1;
        long lastIndex = 10;
        long lastTerm = 3;

        manager.install(ByteBuffer.allocate(0),
                new SnapshotMetadataRequest(leader, term, lastTerm, lastIndex, raw.length),
                (idx, t) -> {});

        manager.install(ByteBuffer.wrap(raw),
                new SnapshotChunkResponse(term, lastIndex, 0, true),
                (idx, t) -> {
                    assertThat(idx).isEqualTo(lastIndex);
                    assertThat(t).isEqualTo(lastTerm);
                });

        assertThat(target.counter).isEqualTo(99);
        assertThat(metrics.numSnapshotsReceived()).isEqualTo(1);
    }

    public void testChunkedInstallFailure() throws Exception {
        ByteBuffer snapshotData = createSnapshotBuffer(persistentState, 42);
        byte[] raw = new byte[snapshotData.remaining()];
        snapshotData.get(raw);

        Address leader = Util.createRandomAddress("leader");
        TestAsyncSnapshot failing = new TestAsyncSnapshot(0);
        failing.readThrows = true;

        AsynchronousSnapshotManager manager = new AsynchronousSnapshotManager(
                createEventLoop(), failing, persistentState, log, noOpSender(), metrics,
                tempDir, raw.length + 1, 1);

        long term = 1;
        long lastIndex = 5;
        long lastTerm = 2;

        manager.install(ByteBuffer.allocate(0),
                new SnapshotMetadataRequest(leader, term, lastTerm, lastIndex, raw.length),
                (idx, t) -> {});

        assertThatThrownBy(() -> manager.install(ByteBuffer.wrap(raw),
                new SnapshotChunkResponse(term, lastIndex, 0, true),
                (idx, t) -> {}))
                .isInstanceOf(StateMachineRestoreException.class)
                .hasCauseInstanceOf(RuntimeException.class);

        assertThat(metrics.numSnapshotsReceived()).isZero();
        assertThat(metrics.numFailedSnapshotsInstalled()).isEqualTo(1);
        assertThat(metrics.numFailedChunkTransfers()).isEqualTo(1);
    }

    public void testFailedChunkedInstallKeepsPreviousSnapshot() throws Exception {
        ByteBuffer previous = createSnapshotBuffer(persistentState, 1);
        byte[] previousBytes = Arrays.copyOfRange(previous.array(), previous.position(), previous.limit());
        log.setSnapshot(new ByteArrayInputStream(previousBytes));

        ByteBuffer snapshotData = createSnapshotBuffer(persistentState, 42);
        byte[] raw = new byte[snapshotData.remaining()];
        snapshotData.get(raw);

        Address leader = Util.createRandomAddress("leader");
        TestAsyncSnapshot failing = new TestAsyncSnapshot(0);
        failing.readThrows = true;

        AsynchronousSnapshotManager manager = new AsynchronousSnapshotManager(
                createEventLoop(), failing, persistentState, log, noOpSender(), metrics,
                tempDir, raw.length + 1, 1);

        long term = 1;
        long lastIndex = 5;
        long lastTerm = 2;

        manager.install(ByteBuffer.allocate(0),
                new SnapshotMetadataRequest(leader, term, lastTerm, lastIndex, raw.length),
                (idx, t) -> {});

        assertThatThrownBy(() -> manager.install(ByteBuffer.wrap(raw),
                new SnapshotChunkResponse(term, lastIndex, 0, true),
                (idx, t) -> {}))
                .isInstanceOf(StateMachineRestoreException.class)
                .hasCauseInstanceOf(RuntimeException.class);

        // The state machine never applied the incoming snapshot, so persisting it would make a restart replay the
        // current log entries on top of a snapshot that already contains them.
        try (InputStream snapshot = log.getSnapshot()) {
            assertThat(snapshot.readAllBytes()).isEqualTo(previousBytes);
        }
    }

    /**
     * A transfer that cannot create its temporary file has not touched the state machine, so it is not a restore
     * failure.
     *
     * @throws Exception if the test setup fails.
     */
    public void testTransferFileFailureIsNotRestoreFailure() throws Exception {
        // A regular file where the manager expects its directory makes creating the transfer file fail.
        Path notADirectory = Files.createTempFile(tempDir, "transfer", ".tmp");
        AsynchronousSnapshotManager manager = new AsynchronousSnapshotManager(
                createEventLoop(), new TestAsyncSnapshot(0), persistentState, log, noOpSender(), metrics,
                notADirectory, 1024, 1);

        Address leader = Util.createRandomAddress("leader");
        assertThatThrownBy(() -> manager.install(ByteBuffer.allocate(0),
                new SnapshotMetadataRequest(leader, 1, 2, 5, 64), (idx, t) -> {}))
                .isInstanceOf(IOException.class);
    }

    /**
     * A snapshot at or below the commit index is acknowledged without starting a transfer.
     *
     * <p>
     * The node already applied past it, so restoring it would roll the state machine back.
     * </p>
     *
     * @throws Exception if the test setup fails.
     */
    public void testStaleSnapshotAcknowledgedWithoutTransfer() throws Exception {
        LogEntries entries = new LogEntries();
        for (int i = 1; i <= 10; i++)
            entries.add(new LogEntry(1, new byte[] {1}));
        log.append(1, entries);
        log.commitIndex(10);

        Address leader = Util.createRandomAddress("leader");
        CapturingSnapshotSender capturingSender = new CapturingSnapshotSender();
        AsynchronousSnapshotManager manager = new AsynchronousSnapshotManager(
                createEventLoop(), new TestAsyncSnapshot(0), persistentState, log, capturingSender, metrics,
                tempDir, 64, 4);

        AtomicLong acknowledged = new AtomicLong(-1);
        manager.install(ByteBuffer.allocate(0),
                new SnapshotMetadataRequest(leader, 1, 1, 5, 128),
                (idx, t) -> acknowledged.set(idx));

        assertThat(acknowledged.get())
                .as("The node acknowledges the snapshot it already holds")
                .isEqualTo(5);
        assertThat(capturingSender.chunkRequestCount.get())
                .as("The node does not pull the snapshot")
                .isZero();
    }

    public void testDuplicateMetadataIgnored() throws Exception {
        Address leader = Util.createRandomAddress("leader");
        TestAsyncSnapshot target = new TestAsyncSnapshot(0);
        CapturingSnapshotSender capturingSender = new CapturingSnapshotSender();

        AsynchronousSnapshotManager manager = new AsynchronousSnapshotManager(
                createEventLoop(), target, persistentState, log, capturingSender, metrics,
                tempDir, 64, 4);

        long term = 1;
        long lastIndex = 5;
        long lastTerm = 2;
        long totalSize = 128;

        manager.install(ByteBuffer.allocate(0),
                new SnapshotMetadataRequest(leader, term, lastTerm, lastIndex, totalSize),
                (idx, t) -> {});

        assertThat(capturingSender.chunkRequestCount.get()).isEqualTo(1);

        manager.install(ByteBuffer.allocate(0),
                new SnapshotMetadataRequest(leader, term, lastTerm, lastIndex, totalSize),
                (idx, t) -> {});

        assertThat(capturingSender.chunkRequestCount.get()).isEqualTo(1);
    }

    public void testSameIndexDifferentLeaderAbortsAndRestarts() throws Exception {
        Address leaderA = Util.createRandomAddress("leader-A");
        Address leaderB = Util.createRandomAddress("leader-B");
        TestAsyncSnapshot target = new TestAsyncSnapshot(0);
        CapturingSnapshotSender capturingSender = new CapturingSnapshotSender();

        AsynchronousSnapshotManager manager = new AsynchronousSnapshotManager(
                createEventLoop(), target, persistentState, log, capturingSender, metrics,
                tempDir, 64, 4);

        long term = 1;
        long lastTerm = 2;
        long lastIndex = 5;
        long totalSize = 128;

        manager.install(ByteBuffer.allocate(0),
                new SnapshotMetadataRequest(leaderA, term, lastTerm, lastIndex, totalSize),
                (idx, t) -> {});

        assertThat(capturingSender.chunkRequestCount.get()).isEqualTo(1);

        manager.install(ByteBuffer.allocate(0),
                new SnapshotMetadataRequest(leaderB, term, lastTerm, lastIndex, totalSize),
                (idx, t) -> {});

        assertThat(capturingSender.chunkRequestCount.get()).isEqualTo(2);
        assertThat(metrics.numFailedChunkTransfers()).isEqualTo(1);
    }

    public void testNewTermRestartsTransfer() throws Exception {
        Address leader = Util.createRandomAddress("leader");
        TestAsyncSnapshot target = new TestAsyncSnapshot(0);
        CapturingSnapshotSender capturingSender = new CapturingSnapshotSender();

        AsynchronousSnapshotManager manager = new AsynchronousSnapshotManager(
                createEventLoop(), target, persistentState, log, capturingSender, metrics,
                tempDir, 64, 4);

        long lastTerm = 2;
        long lastIndex = 5;
        long totalSize = 128;

        manager.install(ByteBuffer.allocate(0),
                new SnapshotMetadataRequest(leader, 1, lastTerm, lastIndex, totalSize),
                (idx, t) -> {});

        assertThat(capturingSender.chunkRequestCount.get()).isEqualTo(1);

        // The same leader won a later election and announces the same snapshot.
        // The leader drops requests from the previous term, so the transfer starts over.
        manager.install(ByteBuffer.allocate(0),
                new SnapshotMetadataRequest(leader, 2, lastTerm, lastIndex, totalSize),
                (idx, t) -> {});

        assertThat(capturingSender.chunkRequestCount.get())
                .as("The transfer requests chunks again")
                .isEqualTo(2);
        assertThat(capturingSender.lastChunkRequestTerm.get())
                .as("The requests carry the new term")
                .isEqualTo(2);
        assertThat(metrics.numFailedChunkTransfers())
                .as("The transfer from the previous term is aborted")
                .isEqualTo(1);
    }

    public void testDifferentMetadataAbortsAndRestarts() throws Exception {
        Address leader = Util.createRandomAddress("leader");
        TestAsyncSnapshot target = new TestAsyncSnapshot(0);
        CapturingSnapshotSender capturingSender = new CapturingSnapshotSender();

        AsynchronousSnapshotManager manager = new AsynchronousSnapshotManager(
                createEventLoop(), target, persistentState, log, capturingSender, metrics,
                tempDir, 64, 4);

        long term = 1;
        long lastTerm = 2;
        long totalSize = 128;

        manager.install(ByteBuffer.allocate(0),
                new SnapshotMetadataRequest(leader, term, lastTerm, 5, totalSize),
                (idx, t) -> {});

        assertThat(capturingSender.chunkRequestCount.get()).isEqualTo(1);

        manager.install(ByteBuffer.allocate(0),
                new SnapshotMetadataRequest(leader, term, lastTerm, 10, totalSize),
                (idx, t) -> {});

        assertThat(capturingSender.chunkRequestCount.get()).isEqualTo(2);
        assertThat(metrics.numFailedChunkTransfers()).isEqualTo(1);
    }

    public void testChunkWithNoActiveTransferIgnored() throws Exception {
        TestAsyncSnapshot target = new TestAsyncSnapshot(0);
        AsynchronousSnapshotManager manager = createManager(target, createEventLoop());

        manager.install(ByteBuffer.wrap(new byte[]{1, 2, 3}),
                new SnapshotChunkResponse(1, 5, 0, false),
                (idx, t) -> {});

        assertThat(metrics.numChunksReceived()).isZero();
    }

    public void testStaleChunkFromPreviousTransferIgnored() throws Exception {
        Address leader = Util.createRandomAddress("leader");
        TestAsyncSnapshot target = new TestAsyncSnapshot(0);

        AsynchronousSnapshotManager manager = new AsynchronousSnapshotManager(
                createEventLoop(), target, persistentState, log, noOpSender(), metrics,
                tempDir, 64, 4);

        manager.install(ByteBuffer.allocate(0),
                new SnapshotMetadataRequest(leader, 1, 2, 10, 128),
                (idx, t) -> {});

        manager.install(ByteBuffer.wrap(new byte[]{1, 2, 3}),
                new SnapshotChunkResponse(1, 5, 0, false),
                (idx, t) -> {});

        assertThat(metrics.numChunksReceived()).isZero();
    }

    public void testOutOfOrderChunks() throws Exception {
        ByteBuffer snapshotData = createSnapshotBuffer(persistentState, 77);
        byte[] raw = new byte[snapshotData.remaining()];
        snapshotData.get(raw);

        Address leader = Util.createRandomAddress("leader");
        TestAsyncSnapshot target = new TestAsyncSnapshot(0);
        PersistentState targetState = new PersistentState();
        int testChunkSize = 16;

        AsynchronousSnapshotManager manager = new AsynchronousSnapshotManager(
                createEventLoop(), target, targetState, log, noOpSender(), metrics,
                tempDir, testChunkSize, 16);

        long term = 1;
        long lastIndex = 5;
        long lastTerm = 2;

        manager.install(ByteBuffer.allocate(0),
                new SnapshotMetadataRequest(leader, term, lastTerm, lastIndex, raw.length),
                (idx, t) -> {});

        int totalChunks = (int) Math.ceil((double) raw.length / testChunkSize);
        int[] order = new int[totalChunks];
        for (int i = 0; i < totalChunks; i++) order[i] = i;
        // Reverse the order
        for (int i = 0; i < totalChunks / 2; i++) {
            int tmp = order[i];
            order[i] = order[totalChunks - 1 - i];
            order[totalChunks - 1 - i] = tmp;
        }

        for (int idx : order) {
            int offset = idx * testChunkSize;
            int len = Math.min(testChunkSize, raw.length - offset);
            boolean last = (idx == totalChunks - 1);

            ByteBuffer chunk = ByteBuffer.wrap(raw, offset, len);
            manager.install(chunk,
                    new SnapshotChunkResponse(term, lastIndex, offset, last),
                    (i, t) -> {});
        }

        assertThat(target.counter).isEqualTo(77);
        assertThat(targetState.getMembers()).containsExactlyInAnyOrderElementsOf(MEMBERS);
        assertThat(metrics.numSnapshotsReceived()).isEqualTo(1);
        assertThat(metrics.numChunksReceived()).isEqualTo(totalChunks);
    }

    public void testTransferToSendsMetadata() throws Exception {
        // The stored snapshot covers the log up to index 5, term 2.
        ByteBuffer snapshot = createSnapshotBuffer(new SnapshotPreamble(5, 2), persistentState, 42);
        log.setSnapshot(new ByteArrayInputStream(snapshot.array(), snapshot.position(), snapshot.remaining()));
        log.currentTerm(3);

        Address dest = Util.createRandomAddress("target");
        long expectedSize = log.snapshotSize();
        AtomicBoolean metadataSent = new AtomicBoolean();

        SnapshotSender capturingSender = new NoOpSnapshotSender() {
            @Override
            public void sendMetadata(Address d, long currTerm, long lastIncludedIndex, long lastIncludedTerm, long totalSize) {
                assertThat(d).isEqualTo(dest);
                assertThat(currTerm).isEqualTo(3);
                assertThat(lastIncludedIndex).isEqualTo(5);
                assertThat(lastIncludedTerm).isEqualTo(2);
                assertThat(totalSize).isEqualTo(expectedSize);
                metadataSent.set(true);
            }
        };

        TestAsyncSnapshot asyncSnapshot = new TestAsyncSnapshot(0);
        AsynchronousSnapshotManager manager = new AsynchronousSnapshotManager(
                createEventLoop(), asyncSnapshot, persistentState, log, capturingSender, metrics,
                tempDir, 256 * 1024, 16);
        manager.transferTo(null, null, dest);

        assertThat(metadataSent.get()).isTrue();
    }

    public void testTransferToServesChunks() throws Exception {
        // The request names the index of the stored snapshot.
        ByteBuffer snapshot = createSnapshotBuffer(new SnapshotPreamble(5, 2), persistentState, 42);
        byte[] expected = new byte[snapshot.remaining()];
        snapshot.duplicate().get(expected);
        log.setSnapshot(new ByteArrayInputStream(snapshot.array(), snapshot.position(), snapshot.remaining()));
        log.currentTerm(3);

        Address dest = Util.createRandomAddress("target");
        int testChunkSize = 16;
        int totalChunks = (int) Math.ceil((double) expected.length / testChunkSize);

        CountDownLatch sendLatch = new CountDownLatch(totalChunks);
        byte[] reassembled = new byte[expected.length];
        AtomicBoolean lastChunkDone = new AtomicBoolean();

        SnapshotSender capturingSender = new NoOpSnapshotSender() {
            @Override
            public void sendChunkResponse(Address d, long currTerm, long lastIncludedIndex, ByteBuffer chunk, long offset, boolean done) {
                assertThat(d).isEqualTo(dest);
                assertThat(currTerm).isEqualTo(3);
                assertThat(lastIncludedIndex).isEqualTo(5);
                chunk.get(reassembled, (int) offset, chunk.remaining());
                if (done) lastChunkDone.set(true);
                sendLatch.countDown();
            }
        };

        TestAsyncSnapshot asyncSnapshot = new TestAsyncSnapshot(0);
        AsynchronousSnapshotManager manager = new AsynchronousSnapshotManager(
                createEventLoop(), asyncSnapshot, persistentState, log, capturingSender, metrics,
                tempDir, testChunkSize, totalChunks);

        SnapshotChunkRequest scr = new SnapshotChunkRequest(3, 5, 0, totalChunks);
        manager.transferTo(null, scr, dest);

        assertThat(sendLatch.await(5, SECONDS)).isTrue();
        assertThat(reassembled).isEqualTo(expected);
        assertThat(lastChunkDone.get()).isTrue();
    }

    /**
     * A chunk request for a snapshot the leader replaced starts the transfer over.
     *
     * <p>
     * The follower started pulling a snapshot at index 5, and the leader then replaced it with one at index 8.
     * </p>
     *
     * @throws Exception if the test setup fails.
     */
    public void testReplacedSnapshotSendsMetadata() throws Exception {
        ByteBuffer snapshot = createSnapshotBuffer(new SnapshotPreamble(8, 2), persistentState, 99);
        log.setSnapshot(new ByteArrayInputStream(snapshot.array(), snapshot.position(), snapshot.remaining()));
        log.currentTerm(3);

        Address dest = Util.createRandomAddress("target");
        AtomicLong announcedIndex = new AtomicLong(-1);
        AtomicInteger chunkCount = new AtomicInteger();
        SnapshotSender capturingSender = new NoOpSnapshotSender() {
            @Override
            public void sendMetadata(Address d, long currTerm, long lastIncludedIndex, long lastIncludedTerm, long totalSize) {
                announcedIndex.set(lastIncludedIndex);
            }

            @Override
            public void sendChunkResponse(Address d, long currTerm, long lastIncludedIndex, ByteBuffer chunk, long offset, boolean done) {
                chunkCount.incrementAndGet();
            }
        };

        // The responses are sent in the calling thread, so the assertions see every one of them.
        AsynchronousSnapshotManager manager = new AsynchronousSnapshotManager(
                createEventLoop(Runnable::run), new TestAsyncSnapshot(0), persistentState, log, capturingSender,
                metrics, tempDir, 16, 4);
        manager.transferTo(null, new SnapshotChunkRequest(3, 5, 0, 4), dest);

        assertThat(chunkCount.get())
                .as("The leader serves no chunk of the new snapshot under the old index")
                .isZero();
        assertThat(announcedIndex.get())
                .as("The leader announces the new snapshot")
                .isEqualTo(8);
    }

    public void testTransferToRequestBeyondSnapshotSize() throws Exception {
        // The request names the index of the stored snapshot.
        ByteBuffer snapshot = createSnapshotBuffer(new SnapshotPreamble(5, 2), persistentState, 42);
        log.setSnapshot(new ByteArrayInputStream(snapshot.array(), snapshot.position(), snapshot.remaining()));
        log.currentTerm(3);

        Address dest = Util.createRandomAddress("target");
        int testChunkSize = 16;
        long snapshotSize = log.snapshotSize();
        int actualChunks = (int) Math.ceil((double) snapshotSize / testChunkSize);
        int requestedChunks = actualChunks + 5;

        CountDownLatch sendLatch = new CountDownLatch(actualChunks);
        AtomicInteger chunkCount = new AtomicInteger();

        SnapshotSender capturingSender = new NoOpSnapshotSender() {
            @Override
            public void sendChunkResponse(Address d, long currTerm, long lastIncludedIndex, ByteBuffer chunk, long offset, boolean done) {
                chunkCount.incrementAndGet();
                sendLatch.countDown();
            }
        };

        TestAsyncSnapshot asyncSnapshot = new TestAsyncSnapshot(0);
        AsynchronousSnapshotManager manager = new AsynchronousSnapshotManager(
                createEventLoop(), asyncSnapshot, persistentState, log, capturingSender, metrics,
                tempDir, testChunkSize, requestedChunks);

        SnapshotChunkRequest scr = new SnapshotChunkRequest(3, 5, 0, requestedChunks);
        manager.transferTo(null, scr, dest);

        assertThat(sendLatch.await(5, SECONDS)).isTrue();
        assertThat(chunkCount.get()).isEqualTo(actualChunks);
    }

    public void testMetricsReset() throws Exception {
        TestSnapshotHandle handle = new TestSnapshotHandle(42);
        TestAsyncSnapshot asyncSnapshot = new TestAsyncSnapshot(0);
        asyncSnapshot.nextHandle = handle;

        AsynchronousSnapshotManager manager = createManager(asyncSnapshot, createEventLoop());

        manager.create(1, idx -> {});
        assertThat(handle.awaitRelease(5, SECONDS)).isTrue();

        assertThat(metrics.numSnapshots()).isEqualTo(1);

        metrics.reset();

        assertThat(metrics.numSnapshots()).isZero();
        assertThat(metrics.numSnapshotsReceived()).isZero();
        assertThat(metrics.numFailedSnapshotsTaken()).isZero();
        assertThat(metrics.numFailedSnapshotsInstalled()).isZero();
        assertThat(metrics.activeTransferTotalChunks()).isZero();
        assertThat(metrics.activeTransferChunksReceived()).isZero();
        assertThat(metrics.activeTransferChunksInFlight()).isZero();
        assertThat(metrics.activeTransferHighestRequested()).isZero();
        assertThat(metrics.activeTransferMissingChunks()).isEmpty();
    }

    @DataProvider
    public Object[][] slidingWindowConfigurations() {
        return new Object[][] {
                // chunkSize, batchSize
                { 16, 4 },
                { 16, 8 },
                { 13, 3 },
                { 37, 5 },
                { 17, 7 },
        };
    }

    @Test(dataProvider = "slidingWindowConfigurations")
    public void testSlidingWindowRefill(int testChunkSize, int testBatchSize) throws Exception {
        byte[] raw = createPaddedSnapshot(persistentState, 42, testChunkSize * 12);

        Address leader = Util.createRandomAddress("leader");
        TestAsyncSnapshot target = new TestAsyncSnapshot(0);
        PersistentState targetState = new PersistentState();

        CapturingSnapshotSender capturingSender = new CapturingSnapshotSender();
        AsynchronousSnapshotManager manager = new AsynchronousSnapshotManager(
                createEventLoop(), target, targetState, log, capturingSender, metrics,
                tempDir, testChunkSize, testBatchSize);

        long term = 1;
        long lastIndex = 5;
        long lastTerm = 2;

        manager.install(ByteBuffer.allocate(0),
                new SnapshotMetadataRequest(leader, term, lastTerm, lastIndex, raw.length), (idx, t) -> {});

        assertThat(capturingSender.chunkRequestCount.get()).isEqualTo(1);

        int totalChunks = (int) Math.ceil((double) raw.length / testChunkSize);
        for (int i = 0; i < totalChunks; i++) {
            int offset = i * testChunkSize;
            int len = Math.min(testChunkSize, raw.length - offset);
            boolean last = (i == totalChunks - 1);

            ByteBuffer chunk = ByteBuffer.wrap(raw, offset, len);
            manager.install(chunk,
                    new SnapshotChunkResponse(term, lastIndex, offset, last), (idx, t) -> {});
        }

        assertThat(capturingSender.chunkRequestCount.get()).isGreaterThan(1);
        assertThat(target.counter).isEqualTo(42);
        assertThat(targetState.getMembers()).containsExactlyInAnyOrderElementsOf(MEMBERS);
        assertThat(metrics.numSnapshotsReceived()).isEqualTo(1);
        assertThat(metrics.numChunksReceived()).isEqualTo(totalChunks);
        assertThat(metrics.numBytesReceived()).isEqualTo(raw.length);
    }

    public void testMetricsGaugesDuringTransfer() throws Exception {
        int testChunkSize = 16;
        int testBatchSize = 16;
        byte[] raw = createPaddedSnapshot(persistentState, 55, testChunkSize * 5);

        Address leader = Util.createRandomAddress("leader");
        TestAsyncSnapshot target = new TestAsyncSnapshot(0);
        PersistentState targetState = new PersistentState();

        AsynchronousSnapshotManager manager = new AsynchronousSnapshotManager(
                createEventLoop(), target, targetState, log, noOpSender(), metrics,
                tempDir, testChunkSize, testBatchSize);

        int totalChunks = (int) Math.ceil((double) raw.length / testChunkSize);

        assertThat(metrics.activeTransferTotalChunks()).isZero();

        long term = 1;
        long lastIndex = 5;
        long lastTerm = 2;

        manager.install(ByteBuffer.allocate(0),
                new SnapshotMetadataRequest(leader, term, lastTerm, lastIndex, raw.length), (idx, t) -> {});

        ByteBuffer firstChunk = ByteBuffer.wrap(raw, 0, Math.min(testChunkSize, raw.length));
        manager.install(firstChunk,
                new SnapshotChunkResponse(term, lastIndex, 0, false), (idx, t) -> {});

        assertThat(metrics.activeTransferTotalChunks()).isEqualTo(totalChunks);
        assertThat(metrics.activeTransferChunksReceived()).isEqualTo(1);
        assertThat(metrics.activeTransferChunksInFlight()).isEqualTo(totalChunks - 1);
        assertThat(metrics.activeTransferHighestRequested()).isEqualTo(totalChunks);

        for (int i = 1; i < totalChunks; i++) {
            int offset = i * testChunkSize;
            int len = Math.min(testChunkSize, raw.length - offset);
            boolean last = (i == totalChunks - 1);

            ByteBuffer chunk = ByteBuffer.wrap(raw, offset, len);
            manager.install(chunk,
                    new SnapshotChunkResponse(term, lastIndex, offset, last), (idx, t) -> {});
        }

        assertThat(metrics.activeTransferTotalChunks()).isZero();
        assertThat(metrics.activeTransferChunksReceived()).isZero();
        assertThat(metrics.activeTransferChunksInFlight()).isZero();
        assertThat(metrics.activeTransferHighestRequested()).isZero();
        assertThat(metrics.activeTransferMissingChunks()).isEmpty();

        assertThat(target.counter).isEqualTo(55);
        assertThat(metrics.numSnapshotsReceived()).isEqualTo(1);
    }

    public void testCreateWithStagedCapability() throws Exception {
        try (FileBasedLog fileLog = createFileBasedLog()) {
            TestSnapshotHandle handle = new TestSnapshotHandle(42);
            TestAsyncSnapshot asyncSnapshot = new TestAsyncSnapshot(0);
            asyncSnapshot.nextHandle = handle;

            AsynchronousSnapshotManager manager = new AsynchronousSnapshotManager(
                    createEventLoop(), asyncSnapshot, persistentState, fileLog, noOpSender(), metrics,
                    tempDir, 256 * 1024, 16);

            AtomicBoolean actionCalled = new AtomicBoolean();
            manager.create(5, idx -> {
                assertThat(idx).isEqualTo(5);
                actionCalled.set(true);
            });

            assertThat(handle.awaitRelease(5, SECONDS)).isTrue();

            assertThat(actionCalled.get()).isTrue();
            assertThat(metrics.numSnapshots()).isEqualTo(1);
            assertThat(countStagedTempFiles()).isZero();

            try (InputStream snapshot = fileLog.getSnapshot()) {
                assertThat(snapshot).isNotNull();

                DataInput in = new DataInputStream(new BufferedInputStream(snapshot));
                PersistentState restored = new PersistentState();
                SnapshotPreamble.readFrom(in, restored, fileLog);
                assertThat(restored.getMembers()).containsExactlyInAnyOrderElementsOf(MEMBERS);
                assertThat(in.readInt()).isEqualTo(42);
            }
        }
    }

    public void testCreateWithStagedCapabilityWriteFailure() throws Exception {
        try (FileBasedLog fileLog = createFileBasedLog()) {
            TestSnapshotHandle handle = new TestSnapshotHandle(42);
            handle.writeThrows = true;
            TestAsyncSnapshot asyncSnapshot = new TestAsyncSnapshot(0);
            asyncSnapshot.nextHandle = handle;

            AsynchronousSnapshotManager manager = new AsynchronousSnapshotManager(
                    createEventLoop(), asyncSnapshot, persistentState, fileLog, noOpSender(), metrics,
                    tempDir, 256 * 1024, 16);

            manager.create(5, idx -> { });

            assertThat(handle.awaitRelease(5, SECONDS)).isTrue();

            assertThat(handle.released.get()).isTrue();
            assertThat(metrics.numSnapshots()).isZero();
            assertThat(metrics.numFailedSnapshotsTaken()).isEqualTo(1);
            assertThat(fileLog.getSnapshot()).isNull();
            assertThat(countStagedTempFiles()).isOne();
        }
    }

    public void testCreateWithStagedCapabilityOverwritesExisting() throws Exception {
        try (FileBasedLog fileLog = createFileBasedLog()) {
            TestAsyncSnapshot asyncSnapshot = new TestAsyncSnapshot(0);
            AsynchronousSnapshotManager manager = new AsynchronousSnapshotManager(
                    createEventLoop(), asyncSnapshot, persistentState, fileLog, noOpSender(), metrics,
                    tempDir, 256 * 1024, 16);

            TestSnapshotHandle first = new TestSnapshotHandle(10);
            asyncSnapshot.nextHandle = first;
            manager.create(1, idx -> { });
            assertThat(first.awaitRelease(5, SECONDS)).isTrue();

            TestSnapshotHandle second = new TestSnapshotHandle(20);
            asyncSnapshot.nextHandle = second;
            manager.create(2, idx -> { });
            assertThat(second.awaitRelease(5, SECONDS)).isTrue();

            assertThat(metrics.numSnapshots()).isEqualTo(2);
            assertThat(countStagedTempFiles()).isZero();

            try (InputStream snapshot = fileLog.getSnapshot()) {
                assertThat(snapshot).isNotNull();

                DataInput in = new DataInputStream(new BufferedInputStream(snapshot));
                PersistentState restored = new PersistentState();
                SnapshotPreamble.readFrom(in, restored, fileLog);
                assertThat(in.readInt()).isEqualTo(20);
            }
        }
    }

    private FileBasedLog createFileBasedLog() throws Exception {
        FileBasedLog fbl = new FileBasedLog();
        fbl.init(tempDir.toString(), null);
        return fbl;
    }

    private long countStagedTempFiles() throws IOException {
        try (DirectoryStream<Path> ds = Files.newDirectoryStream(tempDir, "staged-snapshot-*.tmp")) {
            long count = 0;
            for (Path ignored : ds) {
                count++;
            }
            return count;
        }
    }

    private AsynchronousSnapshotManager createManager(TestAsyncSnapshot asyncSnapshot, RaftEventLoop eventLoop) {
        return new AsynchronousSnapshotManager(eventLoop, asyncSnapshot, persistentState, log, noOpSender(), metrics,
                tempDir, 256 * 1024, 16);
    }

    private RaftEventLoop createEventLoop() {
        return createEventLoop(backgroundExecutor);
    }

    private RaftEventLoop createEventLoop(Executor background) {
        return new RaftEventLoop() {
            @Override
            public <T> CompletionStage<T> submit(Callable<T> callable) {
                CompletableFuture<T> future = new CompletableFuture<>();
                eventLoopExecutor.execute(() -> {
                    try {
                        future.complete(callable.call());
                    } catch (Exception e) {
                        future.completeExceptionally(e);
                    }
                });
                return future;
            }

            @Override
            public Executor executor() {
                return background;
            }
        };
    }

    private static SnapshotSender noOpSender() {
        return new NoOpSnapshotSender();
    }

    private static class NoOpSnapshotSender implements SnapshotSender {
        @Override
        public void send(Address dest, ByteBuffer snapshot, long lastIndex, long lastTerm) { }

        @Override
        public void sendMetadata(Address dest, long currTerm, long lastIncludedIndex, long lastIncludedTerm, long totalSize) { }

        @Override
        public void sendChunkRequest(Address dest, long currTerm, long lastIncludedIndex, int startChunk, int count) { }

        @Override
        public void sendChunkResponse(Address dest, long currTerm, long lastIncludedIndex, ByteBuffer chunk, long offset, boolean done) { }
    }

    private static class CapturingSnapshotSender extends NoOpSnapshotSender {
        final AtomicInteger chunkRequestCount = new AtomicInteger();
        final AtomicLong lastChunkRequestTerm = new AtomicLong();

        @Override
        public void sendChunkRequest(Address dest, long currTerm, long lastIncludedIndex, int startChunk, int count) {
            chunkRequestCount.incrementAndGet();
            lastChunkRequestTerm.set(currTerm);
        }
    }

    private static ByteBuffer createSnapshotBuffer(PersistentState ps, int value) throws Exception {
        return createSnapshotBuffer(new SnapshotPreamble(0, 0), ps, value);
    }

    private static ByteBuffer createSnapshotBuffer(SnapshotPreamble preamble, PersistentState ps, int value)
            throws Exception {
        ByteArrayDataOutputStream out = new ByteArrayDataOutputStream(256, true);
        preamble.writeTo(out, ps);
        out.writeInt(value);
        return ByteBuffer.wrap(out.buffer(), 0, out.position());
    }

    private static byte[] createPaddedSnapshot(PersistentState ps, int value, int minSize) throws Exception {
        ByteArrayDataOutputStream out = new ByteArrayDataOutputStream(minSize * 2, true);
        new SnapshotPreamble(0, 0).writeTo(out, ps);
        out.writeInt(value);
        while (out.position() < minSize) {
            out.writeInt(out.position());
        }
        byte[] result = new byte[out.position()];
        System.arraycopy(out.buffer(), 0, result, 0, out.position());
        return result;
    }

    private static class TestAsyncSnapshot implements AsyncSnapshot {
        int counter;
        volatile SnapshotHandle nextHandle;
        volatile boolean prepareThrows;
        volatile boolean readThrows;
        final AtomicInteger prepareCallCount = new AtomicInteger();

        TestAsyncSnapshot(int initial) {
            this.counter = initial;
        }

        @Override
        public SnapshotHandle prepareSnapshot() throws Exception {
            prepareCallCount.incrementAndGet();
            if (prepareThrows) throw new IOException("simulated prepare failure");
            return nextHandle;
        }

        @Override
        public void readContentFrom(DataInput in) {
            if (readThrows) throw new RuntimeException("simulated read failure");
            try {
                counter = in.readInt();
            } catch (IOException e) {
                throw new RuntimeException(e);
            }
        }
    }

    private static class TestSnapshotHandle implements SnapshotHandle {
        private final int value;
        private final CountDownLatch writeGate;
        private final CountDownLatch writeStarted = new CountDownLatch(1);
        private final CountDownLatch releaseLatch = new CountDownLatch(1);
        final AtomicBoolean released = new AtomicBoolean();
        volatile boolean writeThrows;

        TestSnapshotHandle(int value) {
            this(value, new CountDownLatch(0));
        }

        TestSnapshotHandle(int value, CountDownLatch writeGate) {
            this.value = value;
            this.writeGate = writeGate;
        }

        @Override
        public void writeContentTo(DataOutput out) throws Exception {
            writeStarted.countDown();
            writeGate.await();
            if (writeThrows) throw new IOException("simulated write failure");
            out.writeInt(value);
        }

        @Override
        public void release() {
            released.set(true);
            releaseLatch.countDown();
        }

        boolean awaitRelease(long timeout, TimeUnit unit) throws InterruptedException {
            return releaseLatch.await(timeout, unit);
        }

        boolean awaitWriteStarted(long timeout, TimeUnit unit) throws InterruptedException {
            return writeStarted.await(timeout, unit);
        }
    }
}
