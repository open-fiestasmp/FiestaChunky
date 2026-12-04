package org.popcraft.chunky.util;

import java.nio.file.Path;

public final class TaskProcessLockHolder {
    private TaskProcessLockHolder() {
    }

    public static void main(final String[] args) throws Exception {
        try (final TaskProcessLock lock = new TaskProcessLock(Path.of(args[0]))) {
            if (!lock.tryAcquire()) {
                System.out.println("locked");
                return;
            }
            System.out.println("ready");
            System.out.flush();
            System.in.read();
        }
    }
}
