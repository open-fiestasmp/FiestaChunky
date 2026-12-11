package org.popcraft.chunky;

import org.junit.Test;

import static org.junit.Assert.assertEquals;

public class ChunkProgressTest {
    @Test
    public void completionWaitsForEarlierChunks() {
        final ChunkProgress progress = new ChunkProgress();

        assertEquals(0, progress.markCompleted(2));
        assertEquals(0, progress.markCompleted(1));
        assertEquals(3, progress.markCompleted(0));
    }

    @Test
    public void resumeContinuesAtSavedContiguousCount() {
        final ChunkProgress progress = new ChunkProgress();
        progress.setCompletedCount(12);

        assertEquals(12, progress.markCompleted(14));
        assertEquals(13, progress.markCompleted(12));
        assertEquals(15, progress.markCompleted(13));
    }

    @Test
    public void duplicateCompletionDoesNotAdvanceProgress() {
        final ChunkProgress progress = new ChunkProgress();

        assertEquals(1, progress.markCompleted(0));
        assertEquals(1, progress.markCompleted(0));
        assertEquals(1, progress.completedCount());
    }
}
