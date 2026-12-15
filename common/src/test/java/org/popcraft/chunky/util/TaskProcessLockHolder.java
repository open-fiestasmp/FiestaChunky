package org.popcraft.chunky.util;

import java.nio.file.Path;

public final class TaskProcessLockHolder {
    public static void main(String[] args) throws Exception {
        final TaskProcessLock lock = new TaskProcessLock(Path.of(args[0]));
        if (!lock.tryAcquire()) {
            System.exit(2);
        }
        System.out.println("locked");
        System.out.flush();
        try {
            System.in.read();
        } finally {
            lock.release();
        }
    }
}
