package org.popcraft.chunky;

import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;

final class ChunkProgress {
    private final Set<Long> completedOutOfOrder = new HashSet<>();
    private final Semaphore window;
    private long completedCount;

    ChunkProgress(final int windowSize) {
        if (windowSize < 1) {
            throw new IllegalArgumentException("Progress window must be positive");
        }
        window = new Semaphore(windowSize);
    }

    boolean reserveNext(final long timeout, final TimeUnit unit) throws InterruptedException {
        return window.tryAcquire(timeout, unit);
    }

    synchronized long markCompleted(final long sequence) {
        final long previousCount = completedCount;
        if (sequence < completedCount) {
            return completedCount;
        }
        if (sequence > completedCount) {
            completedOutOfOrder.add(sequence);
            return completedCount;
        }
        do {
            completedCount++;
        } while (completedOutOfOrder.remove(completedCount));
        if (completedCount > previousCount) {
            window.release((int) (completedCount - previousCount));
        }
        return completedCount;
    }

    synchronized long completedCount() {
        return completedCount;
    }

    synchronized void setCompletedCount(final long count) {
        if (count < 0) {
            throw new IllegalArgumentException("Completed chunk count cannot be negative");
        }
        completedCount = count;
        completedOutOfOrder.clear();
    }
}
