package org.popcraft.chunky.util;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.OverlappingFileLockException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

public final class TaskProcessLock implements AutoCloseable {
    private final FileChannel channel;
    private FileLock lock;

    public TaskProcessLock(final Path directory) throws IOException {
        Files.createDirectories(directory);
        this.channel = FileChannel.open(directory.resolve("active-task.lock"), StandardOpenOption.CREATE, StandardOpenOption.WRITE);
    }

    public synchronized boolean tryAcquire() {
        if (lock != null && lock.isValid()) {
            return true;
        }
        try {
            lock = channel.tryLock();
            return lock != null;
        } catch (IOException | OverlappingFileLockException e) {
            return false;
        }
    }

    public synchronized void release() {
        if (lock == null) {
            return;
        }
        try {
            lock.release();
        } catch (IOException ignored) {
        } finally {
            lock = null;
        }
    }

    @Override
    public synchronized void close() {
        release();
        try {
            channel.close();
        } catch (IOException ignored) {
        }
    }
}
