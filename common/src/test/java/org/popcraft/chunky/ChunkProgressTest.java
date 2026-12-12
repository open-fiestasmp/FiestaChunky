package org.popcraft.chunky;

import org.junit.Test;

import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class ChunkProgressTest {
    @Test
    public void completionWaitsForEarlierChunks() throws Exception {
        final ChunkProgress progress = new ChunkProgress(3);

        assertTrue(progress.reserveNext(0, TimeUnit.SECONDS));
        assertTrue(progress.reserveNext(0, TimeUnit.SECONDS));
        assertTrue(progress.reserveNext(0, TimeUnit.SECONDS));
        assertEquals(0, progress.markCompleted(2));
        assertEquals(0, progress.markCompleted(1));
        assertEquals(3, progress.markCompleted(0));
    }

    @Test
    public void resumeContinuesAtSavedContiguousCount() throws Exception {
        final ChunkProgress progress = new ChunkProgress(3);
        progress.setCompletedCount(12);

        assertTrue(progress.reserveNext(0, TimeUnit.SECONDS));
        assertTrue(progress.reserveNext(0, TimeUnit.SECONDS));
        assertTrue(progress.reserveNext(0, TimeUnit.SECONDS));
        assertEquals(12, progress.markCompleted(14));
        assertEquals(13, progress.markCompleted(12));
        assertEquals(15, progress.markCompleted(13));
    }

    @Test
    public void duplicateCompletionDoesNotAdvanceProgress() throws Exception {
        final ChunkProgress progress = new ChunkProgress(2);

        assertTrue(progress.reserveNext(0, TimeUnit.SECONDS));
        assertEquals(1, progress.markCompleted(0));
        assertEquals(1, progress.markCompleted(0));
        assertEquals(1, progress.completedCount());
        assertTrue(progress.reserveNext(0, TimeUnit.SECONDS));
        assertTrue(progress.reserveNext(0, TimeUnit.SECONDS));
        assertFalse(progress.reserveNext(0, TimeUnit.SECONDS));
    }

    @Test
    public void boundsOutOfOrderCompletionsUntilGapCloses() throws Exception {
        final ChunkProgress progress = new ChunkProgress(2);

        assertTrue(progress.reserveNext(0, TimeUnit.SECONDS));
        assertTrue(progress.reserveNext(0, TimeUnit.SECONDS));
        assertFalse(progress.reserveNext(0, TimeUnit.SECONDS));

        assertEquals(0, progress.markCompleted(1));
        assertFalse(progress.reserveNext(0, TimeUnit.SECONDS));
        assertEquals(2, progress.markCompleted(0));
        assertTrue(progress.reserveNext(0, TimeUnit.SECONDS));
        assertTrue(progress.reserveNext(0, TimeUnit.SECONDS));
        assertFalse(progress.reserveNext(0, TimeUnit.SECONDS));
    }
}
