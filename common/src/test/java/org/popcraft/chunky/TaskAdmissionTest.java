package org.popcraft.chunky;

import org.junit.Test;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class TaskAdmissionTest {
    @Test
    public void stopPreventsDeferredGenerationAdmission() {
        final TaskAdmission admission = new TaskAdmission();
        final AtomicBoolean requested = new AtomicBoolean();

        admission.stop(false);

        final boolean processed = admission.start(false, () -> {
            requested.set(true);
            return new CompletableFuture<>();
        }).join();

        assertFalse(requested.get());
        assertFalse(processed);
    }

    @Test
    public void alreadyGeneratedChunkDoesNotRequestGeneration() {
        final TaskAdmission admission = new TaskAdmission();
        final AtomicBoolean requested = new AtomicBoolean();

        final boolean processed = admission.start(true, () -> {
            requested.set(true);
            return new CompletableFuture<>();
        }).join();

        assertFalse(requested.get());
        assertTrue(processed);
    }

    @Test
    public void stopDuringGeneratedCheckDoesNotCountUnscheduledChunk() {
        final TaskAdmission admission = new TaskAdmission();
        final CompletableFuture<Boolean> generatedCheck = new CompletableFuture<>();
        final AtomicBoolean requested = new AtomicBoolean();
        final CompletableFuture<Boolean> processed = generatedCheck.thenCompose(alreadyGenerated ->
                admission.start(alreadyGenerated, () -> {
                    requested.set(true);
                    return new CompletableFuture<>();
                }));

        admission.stop(false);
        generatedCheck.complete(false);

        assertFalse(processed.join());
        assertFalse(requested.get());
    }

    @Test
    public void stopAfterAdmissionKeepsInFlightSuccess() {
        final TaskAdmission admission = new TaskAdmission();
        final CompletableFuture<Void> generation = new CompletableFuture<>();
        final CompletableFuture<Boolean> processed = admission.start(false, () -> generation);

        admission.stop(false);
        generation.complete(null);

        assertTrue(processed.join());
    }

    @Test(timeout = 5000)
    public void stopWaitsOnlyForGenerationApiAdmission() throws Exception {
        final TaskAdmission admission = new TaskAdmission();
        final CountDownLatch apiEntered = new CountDownLatch(1);
        final CountDownLatch returnFuture = new CountDownLatch(1);
        final CountDownLatch stopReturned = new CountDownLatch(1);
        final CompletableFuture<Void> generation = new CompletableFuture<>();
        final AtomicBoolean requestedAfterStop = new AtomicBoolean();

        final Thread starter = new Thread(() -> admission.start(false, () -> {
            apiEntered.countDown();
            try {
                returnFuture.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(e);
            }
            return generation;
        }));
        starter.start();
        assertTrue(apiEntered.await(1, TimeUnit.SECONDS));

        final Thread stopper = new Thread(() -> {
            admission.stop(false);
            stopReturned.countDown();
        });
        stopper.start();
        assertFalse(stopReturned.await(100, TimeUnit.MILLISECONDS));
        returnFuture.countDown();
        starter.join();
        assertTrue(stopReturned.await(1, TimeUnit.SECONDS));

        admission.start(false, () -> {
            requestedAfterStop.set(true);
            return new CompletableFuture<>();
        });
        assertFalse(requestedAfterStop.get());
    }

    @Test
    public void cancellationCannotBeClearedByLaterPause() {
        final TaskAdmission admission = new TaskAdmission();
        admission.stop(true);
        admission.stop(false);
        assertTrue(admission.isCancelled());
        assertTrue(admission.isStopped());
    }
}
