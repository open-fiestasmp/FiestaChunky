package org.popcraft.chunky.util;

import org.junit.Test;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

public class TaskStartTest {
    @Test
    public void concurrentStartsHaveOneWinner() throws Exception {
        final ConcurrentMap<String, Object> tasks = new ConcurrentHashMap<>();
        final CountDownLatch ready = new CountDownLatch(2);
        final CountDownLatch start = new CountDownLatch(1);
        final AtomicInteger scheduled = new AtomicInteger();
        final Object first = new Object();
        final Object second = new Object();
        final var executor = Executors.newFixedThreadPool(2);
        try {
            final var one = executor.submit(() -> {
                ready.countDown();
                start.await();
                return TaskStart.submit(tasks, "world", first, ignored -> scheduled.incrementAndGet());
            });
            final var two = executor.submit(() -> {
                ready.countDown();
                start.await();
                return TaskStart.submit(tasks, "world", second, ignored -> scheduled.incrementAndGet());
            });
            assertTrue(ready.await(1, TimeUnit.SECONDS));
            start.countDown();
            final TaskStart.Result resultOne = one.get(1, TimeUnit.SECONDS);
            final TaskStart.Result resultTwo = two.get(1, TimeUnit.SECONDS);

            assertEquals(1, (resultOne == TaskStart.Result.STARTED ? 1 : 0) + (resultTwo == TaskStart.Result.STARTED ? 1 : 0));
            assertEquals(1, scheduled.get());
            assertTrue(tasks.get("world") == first || tasks.get("world") == second);
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    public void rejectedSubmissionReleasesItsClaim() {
        final ConcurrentMap<String, Object> tasks = new ConcurrentHashMap<>();
        final Object task = new Object();

        final TaskStart.Result result = TaskStart.submit(tasks, "world", task, ignored -> {
            throw new RejectedExecutionException();
        });

        assertEquals(TaskStart.Result.REJECTED, result);
        assertFalse(tasks.containsKey("world"));
    }

    @Test
    public void ambiguousSubmissionFailureRetainsItsClaim() {
        final ConcurrentMap<String, Object> tasks = new ConcurrentHashMap<>();
        final Object task = new Object();
        try {
            TaskStart.submit(tasks, "world", task, ignored -> {
                throw new IllegalStateException("submission state is unknown");
            });
            fail("expected scheduler failure");
        } catch (IllegalStateException expected) {
            assertSame(task, tasks.get("world"));
        }
    }

    @Test
    public void finishSavesWhileClaimedThenReleases() {
        final ConcurrentMap<String, Object> tasks = new ConcurrentHashMap<>();
        final Object task = new Object();
        tasks.put("world", task);

        assertTrue(TaskStart.finish(tasks, "world", task, () -> assertSame(task, tasks.get("world"))));
        assertFalse(tasks.containsKey("world"));
    }

    @Test
    public void staleFinishCannotSaveOrRemoveReplacement() {
        final ConcurrentMap<String, Object> tasks = new ConcurrentHashMap<>();
        final Object oldTask = new Object();
        final Object replacement = new Object();
        tasks.put("world", replacement);
        final AtomicInteger saves = new AtomicInteger();

        assertFalse(TaskStart.finish(tasks, "world", oldTask, saves::incrementAndGet));
        assertEquals(0, saves.get());
        assertSame(replacement, tasks.get("world"));
    }

    @Test
    public void saveKeepsCurrentClaim() {
        final ConcurrentMap<String, Object> tasks = new ConcurrentHashMap<>();
        final Object task = new Object();
        tasks.put("world", task);

        assertTrue(TaskStart.save(tasks, "world", task, () -> assertSame(task, tasks.get("world"))));
        assertSame(task, tasks.get("world"));
    }

    @Test(timeout = 5000)
    public void concurrentStartCannotReplaceUncertainTaskDuringSave() throws Exception {
        final ConcurrentMap<String, Object> tasks = new ConcurrentHashMap<>();
        final Object current = new Object();
        final Object replacement = new Object();
        final CountDownLatch saving = new CountDownLatch(1);
        final CountDownLatch allowSave = new CountDownLatch(1);
        final CountDownLatch startAttempted = new CountDownLatch(1);
        final AtomicInteger scheduled = new AtomicInteger();
        final var executor = Executors.newFixedThreadPool(2);
        tasks.put("world", current);
        try {
            final var save = executor.submit(() -> TaskStart.save(tasks, "world", current, () -> {
                saving.countDown();
                try {
                    assertTrue(allowSave.await(1, TimeUnit.SECONDS));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError(e);
                }
            }));
            assertTrue(saving.await(1, TimeUnit.SECONDS));

            final var start = executor.submit(() -> {
                startAttempted.countDown();
                return TaskStart.submit(tasks, "world", replacement, ignored -> scheduled.incrementAndGet());
            });
            assertTrue(startAttempted.await(1, TimeUnit.SECONDS));
            allowSave.countDown();

            assertTrue(save.get(1, TimeUnit.SECONDS));
            assertEquals(TaskStart.Result.ALREADY_RUNNING, start.get(1, TimeUnit.SECONDS));
            assertSame(current, tasks.get("world"));
            assertEquals(0, scheduled.get());
        } finally {
            allowSave.countDown();
            executor.shutdownNow();
        }
    }

    @Test
    public void finishFailureDoesNotReleaseClaim() {
        final ConcurrentMap<String, Object> tasks = new ConcurrentHashMap<>();
        final Object task = new Object();
        tasks.put("world", task);
        try {
            TaskStart.finish(tasks, "world", task, () -> {
                throw new IllegalStateException("disk failure");
            });
            fail("expected save failure");
        } catch (IllegalStateException expected) {
            assertSame(task, tasks.get("world"));
        }
    }

    @Test
    public void saveFailureDoesNotReleaseClaim() {
        final ConcurrentMap<String, Object> tasks = new ConcurrentHashMap<>();
        final Object task = new Object();
        tasks.put("world", task);
        try {
            TaskStart.save(tasks, "world", task, () -> {
                throw new IllegalStateException("disk failure");
            });
            fail("expected save failure");
        } catch (IllegalStateException expected) {
            assertSame(task, tasks.get("world"));
        }
        assertEquals(TaskStart.Result.ALREADY_RUNNING,
                TaskStart.submit(tasks, "world", new Object(), ignored -> fail("replacement must not start")));
    }
}
