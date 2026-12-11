package org.popcraft.chunky.util;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.OverlappingFileLockException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.BasicFileAttributes;

public final class TaskProcessLock {
    private final Path lockPath;
    private final FileChannel channel;
    private FileLock lock;
    private boolean closed;

    public TaskProcessLock(final Path directory) throws IOException {
        Files.createDirectories(directory);
        this.lockPath = directory.resolve("active-task.lock").toAbsolutePath().normalize();
        this.channel = openLockChannel(this.lockPath);
    }

    private static FileChannel openLockChannel(final Path path) throws IOException {
        if (Files.exists(path, LinkOption.NOFOLLOW_LINKS) && !Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS)) {
            throw new IOException("Chunky task lock is not a regular file: " + path);
        }
        final FileChannel channel = FileChannel.open(path, StandardOpenOption.CREATE, StandardOpenOption.WRITE,
                LinkOption.NOFOLLOW_LINKS);
        try {
            if (!Files.readAttributes(path, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS).isRegularFile()) {
                throw new IOException("Chunky task lock is not a regular file: " + path);
            }
            return channel;
        } catch (IOException | RuntimeException e) {
            try {
                channel.close();
            } catch (IOException closeFailure) {
                e.addSuppressed(closeFailure);
            }
            throw e;
        }
    }

    public Path getLockPath() {
        return this.lockPath;
    }

    public synchronized boolean tryAcquire() {
        if (closed) {
            return false;
        }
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
        close();
    }

    public synchronized void close() {
        if (closed) {
            return;
        }
        release();
        closed = true;
        try {
            channel.close();
        } catch (IOException ignored) {
        } finally {
            lock = null;
        }
    }
}
