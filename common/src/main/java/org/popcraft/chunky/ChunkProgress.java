package org.popcraft.chunky;

import java.util.HashSet;
import java.util.Set;

final class ChunkProgress {
    private final Set<Long> completedOutOfOrder = new HashSet<>();
    private long completedCount;

    synchronized long markCompleted(final long sequence) {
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
