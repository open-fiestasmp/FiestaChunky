package org.popcraft.chunky;

import org.junit.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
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

    @Test
    public void concurrentOutOfOrderCompletionsReleaseTheWindowOnceTheGapCloses() throws Exception {
        final int windowSize = 16;
        final ChunkProgress progress = new ChunkProgress(windowSize);
        for (int sequence = 0; sequence < windowSize; sequence++) {
            assertTrue(progress.reserveNext(0, TimeUnit.SECONDS));
        }

        final CountDownLatch ready = new CountDownLatch(windowSize - 1);
        final CountDownLatch start = new CountDownLatch(1);
        final ExecutorService executor = Executors.newFixedThreadPool(windowSize - 1);
        final List<Future<Long>> completions = new ArrayList<>();
        try {
            for (int sequence = 1; sequence < windowSize; sequence++) {
                final long completedSequence = sequence;
                completions.add(executor.submit(() -> {
                    ready.countDown();
                    if (!start.await(5, TimeUnit.SECONDS)) {
                        throw new AssertionError("completion workers did not start together");
                    }
                    return progress.markCompleted(completedSequence);
                }));
            }
            assertTrue(ready.await(5, TimeUnit.SECONDS));
            start.countDown();
            for (final Future<Long> completion : completions) {
                completion.get(5, TimeUnit.SECONDS);
            }

            assertEquals(0, progress.completedCount());
            assertFalse(progress.reserveNext(0, TimeUnit.SECONDS));
            assertEquals(windowSize, progress.markCompleted(0));
            for (int sequence = 0; sequence < windowSize; sequence++) {
                assertTrue(progress.reserveNext(0, TimeUnit.SECONDS));
            }
            assertFalse(progress.reserveNext(0, TimeUnit.SECONDS));
        } finally {
            start.countDown();
            executor.shutdownNow();
        }
    }
}
