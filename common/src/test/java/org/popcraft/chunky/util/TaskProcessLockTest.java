package org.popcraft.chunky.util;

import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class TaskProcessLockTest {
    @Rule
    public final TemporaryFolder temporaryFolder = new TemporaryFolder();

    @Test
    public void lockPreventsOverlappingPluginLifecycles() throws Exception {
        final TaskProcessLock current = new TaskProcessLock(temporaryFolder.getRoot().toPath());
        final TaskProcessLock reloaded = new TaskProcessLock(temporaryFolder.getRoot().toPath());

        assertTrue(current.tryAcquire());
        assertFalse(reloaded.tryAcquire());
        current.release();
        assertTrue(reloaded.tryAcquire());
        reloaded.release();
    }
}
