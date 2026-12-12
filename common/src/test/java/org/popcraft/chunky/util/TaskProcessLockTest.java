package org.popcraft.chunky.util;

import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.BufferedReader;
import java.io.File;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.junit.Assume.assumeNoException;

public class TaskProcessLockTest {
    @Rule
    public final TemporaryFolder temporaryFolder = new TemporaryFolder();

    @Test
    public void lockPreventsOverlappingPluginLifecycles() throws Exception {
        final Path directory = temporaryFolder.getRoot().toPath();
        final TaskProcessLock current = new TaskProcessLock(directory);
        final TaskProcessLock reloaded = new TaskProcessLock(directory);

        assertEquals(directory.resolve("active-task.lock").toAbsolutePath().normalize(), current.getLockPath());
        assertTrue(current.tryAcquire());
        assertTrue(current.tryAcquire());
        assertFalse(reloaded.tryAcquire());
        current.release();
        assertTrue(reloaded.tryAcquire());
        reloaded.release();
        current.close();
        reloaded.close();
    }

    @Test
    public void closeReleasesLockAndPreventsReuse() throws Exception {
        final Path directory = temporaryFolder.getRoot().toPath();
        final TaskProcessLock current = new TaskProcessLock(directory);
        final TaskProcessLock reloaded = new TaskProcessLock(directory);

        assertTrue(current.tryAcquire());
        current.close();

        assertFalse(current.tryAcquire());
        assertTrue(reloaded.tryAcquire());
        current.close();
        reloaded.release();
        reloaded.close();
    }

    @Test
    public void rejectsSymbolicLinkLockFile() throws Exception {
        final Path directory = temporaryFolder.getRoot().toPath();
        final Path target = directory.resolve("outside.lock");
        Files.createFile(target);
        try {
            Files.createSymbolicLink(directory.resolve("active-task.lock"), target);
        } catch (UnsupportedOperationException | IOException | SecurityException e) {
            assumeNoException(e);
        }

        try {
            new TaskProcessLock(directory);
            fail("expected symbolic-link lock file to be rejected");
        } catch (IOException expected) {
            assertTrue(Files.isSymbolicLink(directory.resolve("active-task.lock")));
        }
    }

    @Test
    public void idleLockChannelClosesAfterDisableForReload() throws Exception {
        final Path directory = temporaryFolder.getRoot().toPath();
        final TaskProcessLock current = new TaskProcessLock(directory);
        final TaskProcessLock reloaded = new TaskProcessLock(directory);

        assertTrue(current.tryAcquire());
        current.closeIfIdle();
        assertTrue(current.tryAcquire());
        assertFalse(reloaded.tryAcquire());

        current.release();
        current.closeIfIdle();
        assertFalse(current.tryAcquire());
        assertTrue(reloaded.tryAcquire());
        reloaded.release();
    }

    @Test
    public void lockExcludesASecondServerProcess() throws Exception {
        final Path directory = temporaryFolder.getRoot().toPath();
        final String testClasses = Path.of(TaskProcessLockHolder.class.getProtectionDomain()
                .getCodeSource().getLocation().toURI()).toString();
        final String mainClasses = Path.of(TaskProcessLock.class.getProtectionDomain()
                .getCodeSource().getLocation().toURI()).toString();
        final String classpath = testClasses + File.pathSeparator + mainClasses;
        final String java = ProcessHandle.current().info().command().orElseThrow();
        final Process child = new ProcessBuilder(java, "-cp", classpath,
                TaskProcessLockHolder.class.getName(), directory.toString())
                .redirectErrorStream(true)
                .start();
        final TaskProcessLock current = new TaskProcessLock(directory);

        try {
            final BufferedReader output = new BufferedReader(new InputStreamReader(child.getInputStream()));
            final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (!output.ready() && child.isAlive() && System.nanoTime() < deadline) {
                Thread.sleep(10);
            }
            assertTrue("child process did not acquire the lock", output.ready());
            assertEquals("locked", output.readLine());
            assertFalse(current.tryAcquire());

            child.getOutputStream().write('\n');
            child.getOutputStream().flush();
            assertTrue(child.waitFor(5, TimeUnit.SECONDS));
            assertEquals(0, child.exitValue());
            assertTrue(current.tryAcquire());
        } finally {
            if (child.isAlive()) {
                child.destroy();
                if (!child.waitFor(5, TimeUnit.SECONDS)) {
                    child.destroyForcibly();
                    child.waitFor(5, TimeUnit.SECONDS);
                }
            }
            current.release();
            current.close();
        }
    }
}
