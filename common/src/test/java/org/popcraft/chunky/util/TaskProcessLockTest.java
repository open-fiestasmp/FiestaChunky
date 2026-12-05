package org.popcraft.chunky.util;

import org.junit.Test;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

public class TaskProcessLockTest {
    @Test
    public void taskDirectoryHasOneOwnerAtATime() throws Exception {
        final Path directory = Files.createTempDirectory("chunky-task-lock-");
        try (final TaskProcessLock first = new TaskProcessLock(directory);
             final TaskProcessLock second = new TaskProcessLock(directory)) {
            assertEquals(directory.resolve("active-task.lock").toAbsolutePath().normalize(), first.getLockPath());
            assertTrue(first.tryAcquire());
            assertFalse(first.tryAcquire());
            assertFalse(second.tryAcquire());
            first.release();
            assertTrue(second.tryAcquire());
        } finally {
            Files.deleteIfExists(directory.resolve("active-task.lock"));
            Files.deleteIfExists(directory);
        }
    }

    @Test(timeout = 10000)
    public void taskLockIsExclusiveAcrossProcesses() throws Exception {
        final Path directory = Files.createTempDirectory("chunky-task-process-lock-");
        final String java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
        final Process process = new ProcessBuilder(java, "-cp", System.getProperty("java.class.path"),
                TaskProcessLockHolder.class.getName(), directory.toString())
                .redirectErrorStream(true)
                .start();
        try {
            try (final BufferedReader output = new BufferedReader(new InputStreamReader(process.getInputStream(), StandardCharsets.UTF_8))) {
                assertEquals("ready", output.readLine());
                try (final TaskProcessLock lock = new TaskProcessLock(directory)) {
                    assertFalse(lock.tryAcquire());
                }
            }
        } finally {
            try {
                process.getOutputStream().write('\n');
                process.getOutputStream().flush();
            } catch (IOException ignored) {
            }
            if (!process.waitFor(5, TimeUnit.SECONDS)) {
                process.destroyForcibly().waitFor();
            }
            Files.deleteIfExists(directory.resolve("active-task.lock"));
            Files.deleteIfExists(directory);
        }
        assertEquals(0, process.exitValue());
    }
}
