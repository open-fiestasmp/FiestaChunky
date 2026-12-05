package org.popcraft.chunky.util;

import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;

public final class TaskStart {
    private TaskStart() {
    }

    public static <T> Result submit(final ConcurrentMap<String, T> tasks, final String world, final T task, final Consumer<T> scheduler) {
        if (tasks.putIfAbsent(world, task) != null) {
            return Result.ALREADY_RUNNING;
        }
        try {
            scheduler.accept(task);
        } catch (RejectedExecutionException e) {
            tasks.remove(world, task);
            return Result.REJECTED;
        }
        return Result.STARTED;
    }

    public static <T> boolean finish(final ConcurrentMap<String, T> tasks, final String world, final T task, final Runnable save) {
        final AtomicBoolean released = new AtomicBoolean();
        tasks.computeIfPresent(world, (key, current) -> {
            if (current != task) {
                return current;
            }
            save.run();
            released.set(true);
            return null;
        });
        return released.get();
    }

    public enum Result {
        STARTED,
        ALREADY_RUNNING,
        REJECTED,
        BUSY,
        NO_TASK,
        ADMISSION_HELD,
        CANCELLED_TASK,
        SAVED_TASK_EXISTS,
        LOAD_FAILED,
        SHUTTING_DOWN
    }
}
