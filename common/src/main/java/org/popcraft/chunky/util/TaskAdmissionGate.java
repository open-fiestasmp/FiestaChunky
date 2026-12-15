package org.popcraft.chunky.util;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.OverlappingFileLockException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.BasicFileAttributes;
import java.nio.file.LinkOption;
import java.util.Optional;
import java.util.function.Supplier;

public final class TaskAdmissionGate implements AutoCloseable {
    private final Path holdFile;
    private final boolean configured;
    private final FileChannel lockChannel;

    public TaskAdmissionGate(final Optional<Path> holdFile) {
        this.configured = holdFile.isPresent();
        if (holdFile.isEmpty()) {
            this.holdFile = null;
            this.lockChannel = null;
            return;
        }
        this.holdFile = holdFile.get().toAbsolutePath().normalize();
        final Path parent = this.holdFile.getParent();
        if (parent == null) {
            this.lockChannel = null;
            return;
        }
        FileChannel channel = null;
        try {
            Files.createDirectories(parent);
            channel = FileChannel.open(this.holdFile.resolveSibling(this.holdFile.getFileName() + ".lock"),
                    StandardOpenOption.CREATE, StandardOpenOption.WRITE, LinkOption.NOFOLLOW_LINKS);
            final Path lockFile = this.holdFile.resolveSibling(this.holdFile.getFileName() + ".lock");
            if (!Files.readAttributes(lockFile, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS).isRegularFile()) {
                channel.close();
                channel = null;
            }
        } catch (IOException | SecurityException | UnsupportedOperationException ignored) {
            if (channel != null) {
                try {
                    channel.close();
                } catch (IOException closeFailure) {
                    ignored.addSuppressed(closeFailure);
                }
                channel = null;
            }
        }
        this.lockChannel = channel;
    }

    public static TaskAdmissionGate unrestricted() {
        return new TaskAdmissionGate(Optional.empty());
    }

    public synchronized TaskStart.Result tryStart(final Supplier<TaskStart.Result> start) {
        if (lockChannel == null) {
            return configured ? TaskStart.Result.ADMISSION_HELD : start.get();
        }
        final FileLock lock;
        try {
            lock = lockChannel.tryLock();
        } catch (IOException | OverlappingFileLockException e) {
            return TaskStart.Result.BUSY;
        }
        if (lock == null) {
            return TaskStart.Result.BUSY;
        }
        try {
            if (isHeld()) {
                return TaskStart.Result.ADMISSION_HELD;
            }
            return start.get();
        } finally {
            try {
                lock.release();
            } catch (IOException ignored) {
            }
        }
    }

    public boolean isUnavailable() {
        return configured && lockChannel == null;
    }

    private boolean isHeld() {
        try {
            Files.readAttributes(holdFile, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
            return true;
        } catch (NoSuchFileException e) {
            try {
                Files.readAttributes(holdFile.getParent(), BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
                return false;
            } catch (IOException | SecurityException ignored) {
                return true;
            }
        } catch (IOException | SecurityException e) {
            return true;
        }
    }

    @Override
    public synchronized void close() {
        if (lockChannel == null) {
            return;
        }
        try {
            lockChannel.close();
        } catch (IOException ignored) {
        }
    }
}
