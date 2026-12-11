package org.popcraft.chunky;

import java.util.concurrent.CompletableFuture;
import java.util.function.Supplier;

final class TaskAdmission {
    private volatile boolean stopped;
    private volatile boolean cancelled;

    synchronized CompletableFuture<Boolean> start(final boolean alreadyGenerated, final Supplier<CompletableFuture<?>> generation) {
        if (stopped) {
            return CompletableFuture.completedFuture(false);
        }
        if (alreadyGenerated) {
            return CompletableFuture.completedFuture(true);
        }
        return generation.get().thenApply(ignored -> true);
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
