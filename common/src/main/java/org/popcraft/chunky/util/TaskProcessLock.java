package org.popcraft.chunky.util;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.OverlappingFileLockException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

public final class TaskProcessLock {
    private final Path lockPath;
    private final FileChannel channel;
    private FileLock lock;

    public TaskProcessLock(final Path directory) throws IOException {
        Files.createDirectories(directory);
        this.lockPath = directory.resolve("active-task.lock").toAbsolutePath().normalize();
        this.channel = FileChannel.open(this.lockPath, StandardOpenOption.CREATE, StandardOpenOption.WRITE);
    }

    public Path getLockPath() {
        return this.lockPath;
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
            lock = null;
        } catch (IOException ignored) {
        }
    }

    public synchronized void closeIfIdle() {
        if (lock != null && lock.isValid()) {
            return;
        }
        try {
            channel.close();
        } catch (IOException ignored) {
        }
    }
}
