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
