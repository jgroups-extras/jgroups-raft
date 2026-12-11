package org.jgroups.raft.filelog;

import static org.assertj.core.api.Assertions.assertThat;
import static org.jgroups.raft.filelog.LogEntryStorage.FILE_HEADER_SIZE;

import org.jgroups.Global;

import org.testng.annotations.Test;

@Test(groups = Global.FUNCTIONAL)
public class FilePositionCacheTest {

    /**
     * Rebasing at an index without an entry has no position to rebase from, so the copy must hold no positions rather
     * than positions pointing to the wrong place in the file.
     */
    public void testDeleteCopyFromMissingEntryCopiesNothing() {
        FilePositionCache cache = new FilePositionCache(0);
        cache.set(1, FILE_HEADER_SIZE);
        cache.set(2, FILE_HEADER_SIZE + 12);
        cache.set(3, FILE_HEADER_SIZE + 24);
        assertThat(cache.getPosition(0)).isEqualTo(FilePositionCache.EMPTY);

        FilePositionCache copy = cache.createDeleteCopyFrom(0, FILE_HEADER_SIZE);

        assertThat(copy.getFirstLogIndex()).isZero();
        for (int i = 1; i <= 3; i++)
            assertThat(copy.getPosition(i)).isEqualTo(FilePositionCache.EMPTY);
    }
}
