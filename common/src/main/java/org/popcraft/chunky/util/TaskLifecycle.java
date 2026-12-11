package org.popcraft.chunky.util;

import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.ConcurrentMap;
import java.util.function.Consumer;
import java.util.function.Supplier;

public final class TaskLifecycle {
    private final Object lock;
    private final TaskAdmissionGate admissionGate;
    private final Set<String> finishing = new HashSet<>();

    public TaskLifecycle(final Object lock) {
        this(lock, TaskAdmissionGate.unrestricted());
    }

    public TaskLifecycle(final Object lock, final TaskAdmissionGate admissionGate) {
        this.lock = lock;
        this.admissionGate = admissionGate;
    }

    public <T> TaskStart.Result submit(final ConcurrentMap<String, T> tasks, final String world, final T task, final Consumer<T> scheduler) {
        return submit(world, () -> TaskStart.submit(tasks, world, task, scheduler));
    }

    public TaskStart.Result submit(final String world, final Supplier<TaskStart.Result> submit) {
        if (Thread.holdsLock(lock)) {
            return TaskStart.Result.BUSY;
        }
        return admissionGate.tryStart(() -> {
            synchronized (lock) {
                if (finishing.contains(world)) {
                    return TaskStart.Result.ALREADY_RUNNING;
                }
                return submit.get();
            }
        });
    }

    /** Keep the world reserved until the finished task's events have been sent. */
    public <T> boolean beginFinish(final ConcurrentMap<String, T> tasks, final String world, final T task, final Runnable save) {
        synchronized (lock) {
            if (!finishing.add(world)) {
                return false;
            }
            try {
                final boolean finished = TaskStart.finish(tasks, world, task, save);
                if (!finished) {
                    finishing.remove(world);
                }
                return finished;
            } catch (RuntimeException | Error e) {
                finishing.remove(world);
                throw e;
            }
        }
    }

    /** Release a world after its task-finish notifications have completed. */
    public void finishEventsComplete(final String world) {
        synchronized (lock) {
            finishing.remove(world);
        }
    }

    public boolean isFinishing(final String world) {
        synchronized (lock) {
            return finishing.contains(world);
        }
    }

    public boolean hasFinishingTasks() {
        synchronized (lock) {
            return !finishing.isEmpty();
        }
    }
}
