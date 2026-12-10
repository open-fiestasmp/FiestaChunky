package org.popcraft.chunky.util;

import org.junit.Test;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.Optional;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

public class TaskLifecycleTest {
    @Test
    public void admissionHoldRejectsTaskBeforeScheduling() throws Exception {
        final Path directory = Files.createTempDirectory("chunky-lifecycle-admission");
        final Path holdFile = directory.resolve("hold");
        Files.writeString(holdFile, "target\n");
        final AtomicInteger scheduled = new AtomicInteger();
        try (TaskAdmissionGate gate = new TaskAdmissionGate(Optional.of(holdFile))) {
            final TaskLifecycle lifecycle = new TaskLifecycle(new Object(), gate);
            final ConcurrentMap<String, Object> tasks = new ConcurrentHashMap<>();

            assertEquals(TaskStart.Result.ADMISSION_HELD,
                    lifecycle.submit(tasks, "world", new Object(), ignored -> scheduled.incrementAndGet()));
            assertTrue(tasks.isEmpty());
            assertEquals(0, scheduled.get());
        }
    }

    @Test
    public void submitFailsClosedWhenCalledWithLifecycleLockHeld() {
        final Object lock = new Object();
        final TaskLifecycle lifecycle = new TaskLifecycle(lock);
        final ConcurrentMap<String, Object> tasks = new ConcurrentHashMap<>();
        final AtomicInteger scheduled = new AtomicInteger();

        synchronized (lock) {
            assertEquals(TaskStart.Result.BUSY,
                    lifecycle.submit(tasks, "world", new Object(), ignored -> scheduled.incrementAndGet()));
        }
        assertTrue(tasks.isEmpty());
        assertEquals(0, scheduled.get());
    }

    @Test(timeout = 5000)
    public void concurrentGateAndLifecycleLocksDoNotDeadlock() throws Exception {
        final Path directory = Files.createTempDirectory("chunky-lifecycle-lock-order");
        final Path holdFile = directory.resolve("hold");
        final Object lock = new Object();
        final CountDownLatch lifecycleLockHeld = new CountDownLatch(1);
        final CountDownLatch gateCallbackEntered = new CountDownLatch(1);
        final AtomicReference<TaskStart.Result> gateResult = new AtomicReference<>();
        final AtomicReference<TaskStart.Result> lifecycleResult = new AtomicReference<>();

        try (TaskAdmissionGate gate = new TaskAdmissionGate(Optional.of(holdFile))) {
            final TaskLifecycle lifecycle = new TaskLifecycle(lock, gate);
            final Thread lifecycleOwner = new Thread(() -> {
                synchronized (lock) {
                    lifecycleLockHeld.countDown();
                    try {
                        if (!gateCallbackEntered.await(1, TimeUnit.SECONDS)) {
                            lifecycleResult.set(TaskStart.Result.BUSY);
                            return;
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        lifecycleResult.set(TaskStart.Result.BUSY);
                        return;
                    }
                    lifecycleResult.set(lifecycle.submit("world", () -> TaskStart.Result.STARTED));
                }
            });
            final Thread gateOwner = new Thread(() -> {
                try {
                    if (!lifecycleLockHeld.await(1, TimeUnit.SECONDS)) {
                        gateResult.set(TaskStart.Result.BUSY);
                        return;
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    gateResult.set(TaskStart.Result.BUSY);
                    return;
                }
                gateResult.set(gate.tryStart(() -> {
                    gateCallbackEntered.countDown();
                    synchronized (lock) {
                        return TaskStart.Result.STARTED;
                    }
                }));
            });

            lifecycleOwner.setDaemon(true);
            gateOwner.setDaemon(true);
            lifecycleOwner.start();
            gateOwner.start();
            lifecycleOwner.join(2000);
            gateOwner.join(2000);

            assertFalse(lifecycleOwner.isAlive());
            assertFalse(gateOwner.isAlive());
            assertEquals(TaskStart.Result.STARTED, gateResult.get());
            assertEquals(TaskStart.Result.BUSY, lifecycleResult.get());
        }
    }

    @Test(timeout = 5000)
    public void competingSubmissionsFinishWithoutLockInversion() throws Exception {
        final Object lock = new Object();
        final TaskLifecycle lifecycle = new TaskLifecycle(lock);
        final CountDownLatch firstInTransaction = new CountDownLatch(1);
        final CountDownLatch secondAttempting = new CountDownLatch(1);
        final CountDownLatch releaseFirst = new CountDownLatch(1);
        final AtomicReference<TaskStart.Result> firstResult = new AtomicReference<>();
        final AtomicReference<TaskStart.Result> secondResult = new AtomicReference<>();
        final Thread first = new Thread(() -> firstResult.set(lifecycle.submit("first", () -> {
            firstInTransaction.countDown();
            try {
                if (!releaseFirst.await(1, TimeUnit.SECONDS)) {
                    return TaskStart.Result.BUSY;
                }
                return TaskStart.Result.STARTED;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return TaskStart.Result.BUSY;
            }
        })));
        final Thread second = new Thread(() -> {
            secondAttempting.countDown();
            secondResult.set(lifecycle.submit("second", () -> TaskStart.Result.STARTED));
        });

        first.start();
        assertTrue(firstInTransaction.await(1, TimeUnit.SECONDS));
        second.start();
        assertTrue(secondAttempting.await(1, TimeUnit.SECONDS));
        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(1);
        try {
            while (second.getState() != Thread.State.BLOCKED && System.nanoTime() < deadline) {
                Thread.yield();
            }
            assertEquals(Thread.State.BLOCKED, second.getState());
        } finally {
            releaseFirst.countDown();
        }
        first.join(1000);
        second.join(1000);

        assertFalse(first.isAlive());
        assertFalse(second.isAlive());
        assertEquals(TaskStart.Result.STARTED, firstResult.get());
        assertEquals(TaskStart.Result.STARTED, secondResult.get());
    }

    @Test
    public void replacementCannotStartUntilFinishEventsComplete() {
        final TaskLifecycle lifecycle = new TaskLifecycle(new Object());
        final ConcurrentMap<String, Object> tasks = new ConcurrentHashMap<>();
        final Object current = new Object();
        final Object replacement = new Object();
        final AtomicInteger scheduled = new AtomicInteger();
        tasks.put("world", current);

        assertTrue(lifecycle.beginFinish(tasks, "world", current, () -> {}));
        assertFalse(tasks.containsKey("world"));
        assertTrue(lifecycle.isFinishing("world"));
        assertEquals(TaskStart.Result.ALREADY_RUNNING,
                lifecycle.submit(tasks, "world", replacement, ignored -> scheduled.incrementAndGet()));
        assertEquals(0, scheduled.get());

        lifecycle.finishEventsComplete("world");
        assertEquals(TaskStart.Result.STARTED,
                lifecycle.submit(tasks, "world", replacement, ignored -> scheduled.incrementAndGet()));
        assertEquals(1, scheduled.get());
    }

    @Test(timeout = 5000)
    public void concurrentReplacementCannotStartDuringFinishEvents() throws Exception {
        final TaskLifecycle lifecycle = new TaskLifecycle(new Object());
        final ConcurrentMap<String, Object> tasks = new ConcurrentHashMap<>();
        final Object current = new Object();
        final Object replacement = new Object();
        final AtomicReference<TaskStart.Result> result = new AtomicReference<>();
        final CountDownLatch attempted = new CountDownLatch(1);
        final CountDownLatch completed = new CountDownLatch(1);
        tasks.put("world", current);
        assertTrue(lifecycle.beginFinish(tasks, "world", current, () -> {}));

        final Thread starter = new Thread(() -> {
            result.set(lifecycle.submit(tasks, "world", replacement, ignored -> {}));
            attempted.countDown();
        });
        starter.start();
        assertTrue(attempted.await(1, TimeUnit.SECONDS));
        assertEquals(TaskStart.Result.ALREADY_RUNNING, result.get());

        lifecycle.finishEventsComplete("world");
        final Thread retry = new Thread(() -> {
            result.set(lifecycle.submit(tasks, "world", replacement, ignored -> {}));
            completed.countDown();
        });
        retry.start();
        assertTrue(completed.await(1, TimeUnit.SECONDS));
        assertEquals(TaskStart.Result.STARTED, result.get());
    }

    @Test
    public void staleFinishDoesNotLeaveWorldBlocked() {
        final TaskLifecycle lifecycle = new TaskLifecycle(new Object());
        final ConcurrentMap<String, Object> tasks = new ConcurrentHashMap<>();
        final Object current = new Object();
        final Object replacement = new Object();
        tasks.put("world", current);

        assertFalse(lifecycle.beginFinish(tasks, "world", new Object(), () -> {}));
        assertFalse(lifecycle.isFinishing("world"));
        assertEquals(TaskStart.Result.ALREADY_RUNNING,
                lifecycle.submit(tasks, "world", replacement, ignored -> {}));
        assertEquals(current, tasks.get("world"));
    }

    @Test
    public void saveFailureClearsFinishGateAndRetainsTask() {
        final TaskLifecycle lifecycle = new TaskLifecycle(new Object());
        final ConcurrentMap<String, Object> tasks = new ConcurrentHashMap<>();
        final Object current = new Object();
        tasks.put("world", current);

        try {
            lifecycle.beginFinish(tasks, "world", current, () -> {
                throw new IllegalStateException("save failed");
            });
            fail("expected save failure");
        } catch (IllegalStateException expected) {
            assertFalse(lifecycle.isFinishing("world"));
            assertEquals(current, tasks.get("world"));
        }
    }
}
