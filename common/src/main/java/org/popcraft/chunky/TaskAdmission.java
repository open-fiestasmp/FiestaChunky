package org.popcraft.chunky;

import java.util.concurrent.CompletableFuture;
import java.util.function.Supplier;

final class TaskAdmission {
    private volatile boolean stopped;
    private volatile boolean cancelled;

    synchronized <T> CompletableFuture<T> start(final boolean alreadyGenerated, final Supplier<CompletableFuture<T>> generation) {
        if (stopped || alreadyGenerated) {
            return CompletableFuture.completedFuture(null);
        }
        return generation.get();
    }

    synchronized void stop(final boolean cancelled) {
        this.cancelled |= cancelled;
        stopped = true;
    }

    synchronized void restoreCancelled(final boolean cancelled) {
        this.cancelled = cancelled;
    }

    boolean isStopped() {
        return stopped;
    }

    boolean isCancelled() {
        return cancelled;
    }
}
