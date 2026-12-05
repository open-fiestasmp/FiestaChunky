package org.popcraft.chunky;

import java.util.concurrent.CompletableFuture;
import java.util.function.Supplier;

final class TaskAdmission {
    private volatile boolean stopped;
    private volatile boolean cancelled;

    synchronized <T> Request<T> start(final boolean alreadyGenerated, final Supplier<CompletableFuture<T>> generation) {
        if (stopped) {
            return new Request<>(false, CompletableFuture.completedFuture(null));
        }
        return new Request<>(true, alreadyGenerated ? CompletableFuture.completedFuture(null) : generation.get());
    }

    synchronized void stop(final boolean cancelled) {
        this.cancelled |= cancelled;
        stopped = true;
    }

    boolean isStopped() {
        return stopped;
    }

    boolean isCancelled() {
        return cancelled;
    }

    record Request<T>(boolean admitted, CompletableFuture<T> future) {
    }
}
