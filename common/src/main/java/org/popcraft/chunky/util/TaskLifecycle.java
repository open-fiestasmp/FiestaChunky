package org.popcraft.chunky.util;

import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.ConcurrentMap;
import java.util.function.Consumer;

public final class TaskLifecycle {
    private final Object lock;
    private final TaskAdmissionGate admissionGate;
    private final Set<String> finishing = new HashSet<>();
    private volatile boolean hasFinishingTasks;

    public TaskLifecycle(final Object lock) {
        this(lock, TaskAdmissionGate.unrestricted());
    }

    public TaskLifecycle(final Object lock, final TaskAdmissionGate admissionGate) {
        this.lock = lock;
        this.admissionGate = admissionGate;
    }

    public <T> TaskStart.Result submit(final ConcurrentMap<String, T> tasks, final String world, final T task,
                                       final Consumer<T> scheduler) {
        return admissionGate.tryStart(() -> {
            synchronized (lock) {
                if (finishing.contains(world)) {
                    return TaskStart.Result.ALREADY_RUNNING;
                }
                return TaskStart.submit(tasks, world, task, scheduler);
            }
        });
    }

    public <T, U> TaskStart.Result submit(final ConcurrentMap<String, T> tasks,
                                         final ConcurrentMap<String, U> conflictingTasks,
                                         final String world, final T task, final Consumer<T> scheduler) {
        return submit(tasks, conflictingTasks, world, task, false, false, scheduler);
    }

    public <T, U> TaskStart.Result submit(final ConcurrentMap<String, T> tasks,
                                         final ConcurrentMap<String, U> conflictingTasks,
                                         final String world, final T task, final boolean savedTaskExists,
                                         final boolean replaceSavedTask, final Consumer<T> scheduler) {
        return admissionGate.tryStart(() -> {
            synchronized (lock) {
                if (finishing.contains(world) || tasks.containsKey(world) || conflictingTasks.containsKey(world)) {
                    return TaskStart.Result.ALREADY_RUNNING;
                }
                if (savedTaskExists && !replaceSavedTask) {
                    return TaskStart.Result.SAVED_TASK_EXISTS;
                }
                return TaskStart.submit(tasks, world, task, scheduler);
            }
        });
    }

    public <T> boolean beginFinish(final ConcurrentMap<String, T> tasks, final String world, final T task,
                                  final Runnable save) {
        synchronized (lock) {
            if (!finishing.add(world)) {
                return false;
            }
            hasFinishingTasks = true;
            try {
                final boolean finished = TaskStart.finish(tasks, world, task, save);
                if (!finished) {
                    finishing.remove(world);
                    hasFinishingTasks = !finishing.isEmpty();
                }
                return finished;
            } catch (RuntimeException | Error e) {
                finishing.remove(world);
                hasFinishingTasks = !finishing.isEmpty();
                throw e;
            }
        }
    }

    public void finishEventsComplete(final String world) {
        synchronized (lock) {
            finishing.remove(world);
            hasFinishingTasks = !finishing.isEmpty();
        }
    }

    public boolean isFinishing(final String world) {
        synchronized (lock) {
            return finishing.contains(world);
        }
    }

    public boolean hasFinishingTasks() {
        return hasFinishingTasks;
    }
}
