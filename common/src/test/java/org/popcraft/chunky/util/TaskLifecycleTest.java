package org.popcraft.chunky.util;

import org.junit.Test;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

public class TaskLifecycleTest {
    @Test
    public void admissionHoldRejectsGenerationBeforeScheduling() throws Exception {
        final Path directory = Files.createTempDirectory("chunky-lifecycle-admission");
        final Path holdFile = directory.resolve("hold");
        final AtomicInteger scheduled = new AtomicInteger();
        try (TaskAdmissionGate gate = new TaskAdmissionGate(Optional.of(holdFile))) {
            Files.writeString(holdFile, "target\n");
            final TaskLifecycle lifecycle = new TaskLifecycle(new Object(), gate);
            assertEquals(TaskStart.Result.ADMISSION_HELD,
                    lifecycle.submit(new ConcurrentHashMap<>(), "world", new Object(), ignored -> scheduled.incrementAndGet()));
            assertEquals(TaskStart.Result.ADMISSION_HELD,
                    lifecycle.submit(new ConcurrentHashMap<>(), new ConcurrentHashMap<>(), "world", new Object(),
                            ignored -> scheduled.incrementAndGet()));
            assertEquals(0, scheduled.get());
        }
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
        assertTrue(lifecycle.hasFinishingTasks());
        assertEquals(TaskStart.Result.ALREADY_RUNNING,
                lifecycle.submit(tasks, "world", replacement, ignored -> scheduled.incrementAndGet()));
        assertEquals(0, scheduled.get());

        lifecycle.finishEventsComplete("world");
        assertFalse(lifecycle.hasFinishingTasks());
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
    public void finishingStateRemainsBusyUntilEveryWorldCompletesEvents() {
        final TaskLifecycle lifecycle = new TaskLifecycle(new Object());
        final ConcurrentMap<String, Object> tasks = new ConcurrentHashMap<>();
        final Object first = new Object();
        final Object second = new Object();
        tasks.put("first", first);
        tasks.put("second", second);

        assertTrue(lifecycle.beginFinish(tasks, "first", first, () -> {}));
        assertTrue(lifecycle.beginFinish(tasks, "second", second, () -> {}));
        assertTrue(lifecycle.hasFinishingTasks());

        lifecycle.finishEventsComplete("first");
        assertTrue(lifecycle.hasFinishingTasks());
        lifecycle.finishEventsComplete("second");
        assertFalse(lifecycle.hasFinishingTasks());
    }

    @Test
    public void staleFinishDoesNotLeaveWorldBlocked() {
        final TaskLifecycle lifecycle = new TaskLifecycle(new Object());
        final ConcurrentMap<String, Object> tasks = new ConcurrentHashMap<>();
        final Object current = new Object();
        tasks.put("world", current);

        assertFalse(lifecycle.beginFinish(tasks, "world", new Object(), () -> {}));
        assertFalse(lifecycle.isFinishing("world"));
        assertEquals(TaskStart.Result.ALREADY_RUNNING,
                lifecycle.submit(tasks, "world", new Object(), ignored -> {}));
        assertEquals(current, tasks.get("world"));
    }

    @Test
    public void generationAndTrimCannotOwnTheSameWorld() {
        final TaskLifecycle lifecycle = new TaskLifecycle(new Object());
        final ConcurrentMap<String, Object> generationTasks = new ConcurrentHashMap<>();
        final ConcurrentMap<String, Object> trimTasks = new ConcurrentHashMap<>();
        final Object generation = new Object();
        final Object trim = new Object();

        assertEquals(TaskStart.Result.STARTED,
                lifecycle.submit(generationTasks, trimTasks, "world", generation, ignored -> {}));
        assertEquals(TaskStart.Result.ALREADY_RUNNING,
                lifecycle.submit(trimTasks, generationTasks, "world", trim, ignored -> {}));
        assertTrue(lifecycle.beginFinish(generationTasks, "world", generation, () -> {}));
        assertEquals(TaskStart.Result.ALREADY_RUNNING,
                lifecycle.submit(trimTasks, generationTasks, "world", trim, ignored -> {}));
        lifecycle.finishEventsComplete("world");
        assertEquals(TaskStart.Result.STARTED,
                lifecycle.submit(trimTasks, generationTasks, "world", trim, ignored -> {}));
    }

    @Test
    public void savedTaskCannotBeReplacedWithoutConfirmation() {
        final TaskLifecycle lifecycle = new TaskLifecycle(new Object());
        final ConcurrentMap<String, Object> generationTasks = new ConcurrentHashMap<>();
        final ConcurrentMap<String, Object> trimTasks = new ConcurrentHashMap<>();
        final Object task = new Object();
        final AtomicInteger scheduled = new AtomicInteger();

        assertEquals(TaskStart.Result.SAVED_TASK_EXISTS,
                lifecycle.submit(generationTasks, trimTasks, "world", task, true, false,
                        ignored -> scheduled.incrementAndGet()));
        assertTrue(generationTasks.isEmpty());
        assertEquals(TaskStart.Result.STARTED,
                lifecycle.submit(generationTasks, trimTasks, "world", task, true, true,
                        ignored -> scheduled.incrementAndGet()));
        assertEquals(1, scheduled.get());
    }

    @Test(timeout = 5000)
    public void concurrentGenerationAndTrimHaveOneWinner() throws Exception {
        final TaskLifecycle lifecycle = new TaskLifecycle(new Object());
        final ConcurrentMap<String, Object> generationTasks = new ConcurrentHashMap<>();
        final ConcurrentMap<String, Object> trimTasks = new ConcurrentHashMap<>();
        final Object generation = new Object();
        final Object trim = new Object();
        final CountDownLatch ready = new CountDownLatch(2);
        final CountDownLatch start = new CountDownLatch(1);
        final AtomicInteger scheduled = new AtomicInteger();
        final AtomicReference<TaskStart.Result> generationResult = new AtomicReference<>();
        final AtomicReference<TaskStart.Result> trimResult = new AtomicReference<>();
        final Thread generationStarter = new Thread(() -> {
            ready.countDown();
            try {
                start.await();
                generationResult.set(lifecycle.submit(generationTasks, trimTasks, "world", generation, ignored -> scheduled.incrementAndGet()));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
        final Thread trimStarter = new Thread(() -> {
            ready.countDown();
            try {
                start.await();
                trimResult.set(lifecycle.submit(trimTasks, generationTasks, "world", trim, ignored -> scheduled.incrementAndGet()));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
        generationStarter.start();
        trimStarter.start();
        assertTrue(ready.await(1, TimeUnit.SECONDS));
        start.countDown();
        generationStarter.join(1_000);
        trimStarter.join(1_000);

        assertEquals(1, (generationResult.get() == TaskStart.Result.STARTED ? 1 : 0)
                + (trimResult.get() == TaskStart.Result.STARTED ? 1 : 0));
        assertEquals(1, scheduled.get());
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
            assertFalse(lifecycle.hasFinishingTasks());
            assertEquals(current, tasks.get("world"));
        }
    }
}
