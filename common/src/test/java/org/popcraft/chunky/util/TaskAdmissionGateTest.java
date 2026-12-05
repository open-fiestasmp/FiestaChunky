package org.popcraft.chunky.util;

import org.junit.Test;

import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class TaskAdmissionGateTest {
    @Test
    public void holdBlocksAdmissionUntilRemoved() throws Exception {
        final Path directory = Files.createTempDirectory("chunky-admission");
        final Path holdFile = directory.resolve("hold");
        final AtomicBoolean started = new AtomicBoolean();
        try (TaskAdmissionGate gate = new TaskAdmissionGate(Optional.of(holdFile))) {
            Files.writeString(holdFile, "target\n");
            assertEquals(TaskStart.Result.ADMISSION_HELD,
                    gate.tryStart(() -> start(started)));
            assertFalse(started.get());

            Files.delete(holdFile);
            assertEquals(TaskStart.Result.STARTED, gate.tryStart(() -> start(started)));
            assertTrue(started.get());
        }
    }

    @Test
    public void lockContentionFailsClosed() throws Exception {
        final Path directory = Files.createTempDirectory("chunky-admission-lock");
        final Path holdFile = directory.resolve("hold");
        final Path lockFile = directory.resolve("hold.lock");
        final AtomicBoolean started = new AtomicBoolean();
        try (TaskAdmissionGate gate = new TaskAdmissionGate(Optional.of(holdFile));
             FileChannel channel = FileChannel.open(lockFile, StandardOpenOption.WRITE);
             FileLock lock = channel.lock()) {
            assertEquals(TaskStart.Result.BUSY, gate.tryStart(() -> start(started)));
            assertFalse(started.get());
        }
    }

    @Test
    public void missingHoldDirectoryFailsClosed() throws Exception {
        final Path directory = Files.createTempDirectory("chunky-admission-missing");
        final Path holdFile = directory.resolve("hold");
        final Path movedDirectory = directory.resolveSibling(directory.getFileName() + "-moved");
        final AtomicBoolean started = new AtomicBoolean();
        try (TaskAdmissionGate gate = new TaskAdmissionGate(Optional.of(holdFile))) {
            Files.move(directory, movedDirectory);
            assertEquals(TaskStart.Result.ADMISSION_HELD,
                    gate.tryStart(() -> start(started)));
            assertFalse(started.get());
        } finally {
            if (Files.exists(movedDirectory)) {
                Files.move(movedDirectory, directory);
            }
        }
    }

    private static TaskStart.Result start(final AtomicBoolean started) {
        started.set(true);
        return TaskStart.Result.STARTED;
    }
}
