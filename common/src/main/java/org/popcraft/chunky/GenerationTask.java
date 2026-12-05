package org.popcraft.chunky;

import org.popcraft.chunky.api.event.task.GenerationCompleteEvent;
import org.popcraft.chunky.api.event.task.GenerationProgressEvent;
import org.popcraft.chunky.api.event.task.GenerationStartEvent;
import org.popcraft.chunky.event.task.GenerationTaskFinishEvent;
import org.popcraft.chunky.event.task.GenerationTaskUpdateEvent;
import org.popcraft.chunky.iterator.ChunkIterator;
import org.popcraft.chunky.iterator.ChunkIteratorFactory;
import org.popcraft.chunky.platform.Sender;
import org.popcraft.chunky.shape.Shape;
import org.popcraft.chunky.shape.ShapeFactory;
import org.popcraft.chunky.util.ChunkCoordinate;
import org.popcraft.chunky.util.Input;
import org.popcraft.chunky.util.MaxWorkingCount;
import org.popcraft.chunky.util.Pair;
import org.popcraft.chunky.util.RateLimiter;
import org.popcraft.chunky.util.RegionCache;
import org.popcraft.chunky.util.RegionStatusReader;
import org.popcraft.chunky.util.TranslationKey;

import java.util.Deque;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Optional;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

public class GenerationTask implements Runnable {
    private static final double SAMPLE_INTERVAL = 1000d * Math.max(Input.tryInteger(System.getProperty("chunky.sampleInterval")).orElse(30), 30);
    private static final double SAMPLE_SUB_INTERVAL = SAMPLE_INTERVAL / 30;
    private static final long AUTO_SAVE_INTERVAL = 1000L * Math.max(Input.tryInteger(System.getProperty("chunky.autoSaveInterval")).orElse(60), 0);
    private final Chunky chunky;
    private final Selection selection;
    private final Shape shape;
    private final AtomicLong startTime = new AtomicLong();
    private final AtomicLong updateTime = new AtomicLong();
    private final AtomicLong finishedChunks = new AtomicLong();
    private final NavigableMap<Long, Long> completedRanges = new TreeMap<>();
    private final Deque<Pair<Long, AtomicLong>> updateSamples = new ConcurrentLinkedDeque<>();
    private final Progress progress;
    private final RegionCache.WorldState worldState;
    private final RateLimiter rateLimiter;
    private final TaskAdmission admission = new TaskAdmission();
    private ChunkIterator chunkIterator;
    private boolean continued;
    private long prevTime;
    private long lastAutomaticSave, autoSaveCount, autoSaveTime;
    private String owner;

    public GenerationTask(final Chunky chunky, final Selection selection, final long count, final long time, final boolean cancelled) {
        this(chunky, selection);
        this.chunkIterator = ChunkIteratorFactory.getChunkIterator(selection, count);
        this.finishedChunks.set(count);
        if (cancelled) {
            this.admission.stop(true);
        }
        this.continued = true;
        this.prevTime = time;
    }

    public GenerationTask(final Chunky chunky, final Selection selection) {
        this.chunky = chunky;
        this.selection = selection;
        this.chunkIterator = ChunkIteratorFactory.getChunkIterator(selection);
        this.shape = ShapeFactory.getShape(selection);
        this.progress = new Progress(selection.world().getName());
        this.worldState = chunky.getRegionCache().getWorld(selection.world().getName());
        this.rateLimiter = new RateLimiter((long) SAMPLE_INTERVAL, selection.rateLimit());
    }

    private synchronized void update(final long chunkIndex, final int chunkX, final int chunkZ, final boolean loaded) {
        final long previousCount = finishedChunks.get();
        final long chunkCount = completeChunk(chunkIndex);
        final long currentTime = System.currentTimeMillis();
        final Pair<Long, AtomicLong> bin = updateSamples.peekLast();
        if (loaded) {
            worldState.setGenerated(chunkX, chunkZ);
            if (!admission.isStopped()) {
                if (bin != null && currentTime - bin.left() < SAMPLE_SUB_INTERVAL) {
                    bin.right().addAndGet(1);
                } else if (updateSamples.add(Pair.of(currentTime, new AtomicLong(1)))) {
                    while (!updateSamples.isEmpty() && currentTime - updateSamples.peek().left() > SAMPLE_INTERVAL) {
                        updateSamples.poll();
                    }
                }
            }
        }
        if (admission.isStopped() || chunkCount == previousCount) {
            return;
        }
        progress.chunkCount = chunkCount;
        progress.percentComplete = 100f * chunkCount / chunkIterator.total();
        final Pair<Long, AtomicLong> oldest = updateSamples.peek();
        final long oldestTime = oldest == null ? currentTime : oldest.left();
        final long chunksLeft = chunkIterator.total() - chunkCount;
        final double timeDiff = (currentTime - oldestTime) / 1e3;
        if (chunksLeft > 0 && timeDiff < 1e-1) {
            return;
        }
        long sampleCount = 0;
        for (Pair<Long, AtomicLong> b : updateSamples) {
            sampleCount += b.right().get();
        }
        final double rate = rateLimiter.getLimit() > 0 ? rateLimiter.rate(currentTime) : timeDiff > 0 ? sampleCount / timeDiff : 0;
        if (chunksLeft > 0 && rate <= 0) {
            return;
        }
        progress.rate = rate;
        final long time;
        if (chunksLeft == 0) {
            time = (prevTime + (currentTime - startTime.get())) / 1000;
            progress.complete = true;
        } else {
            time = (long) (chunksLeft / progress.rate);
        }
        progress.hours = time / 3600;
        progress.minutes = (time - progress.hours * 3600) / 60;
        progress.seconds = time - progress.hours * 3600 - progress.minutes * 60;
        progress.chunkX = chunkX;
        progress.chunkZ = chunkZ;
        chunky.getEventBus().call(new GenerationProgressEvent(progress.world, progress.chunkCount, progress.complete, progress.percentComplete, progress.hours, progress.minutes, progress.seconds, progress.rate, progress.chunkX, progress.chunkZ));
        if (progress.complete) {
            progress.sendUpdate(chunky.getServer().getConsole());
            if (owner != null) {
                chunky.getServer().getPlayer(owner).ifPresent(progress::sendUpdate);
            }
            chunky.getEventBus().call(new GenerationTaskUpdateEvent(this));
            return;
        }
        final boolean silentMode = chunky.getConfig().isSilent();
        final boolean updateIntervalElapsed = ((currentTime - updateTime.get()) / 1e3) > chunky.getConfig().getUpdateInterval();
        if (updateIntervalElapsed) {
            if (!silentMode) {
                progress.sendUpdate(chunky.getServer().getConsole());
            }
            chunky.getEventBus().call(new GenerationTaskUpdateEvent(this));
            updateTime.set(currentTime);
        }
    }

    private long completeChunk(final long chunkIndex) {
        final long count = finishedChunks.get();
        if (chunkIndex < count) {
            return count;
        }
        final Map.Entry<Long, Long> lower = completedRanges.floorEntry(chunkIndex);
        if (lower != null && lower.getValue() >= chunkIndex) {
            return count;
        }
        long start = chunkIndex;
        long end = chunkIndex;
        if (lower != null && lower.getValue() + 1 == chunkIndex) {
            start = lower.getKey();
            completedRanges.remove(lower.getKey());
        }
        final Map.Entry<Long, Long> higher = completedRanges.ceilingEntry(chunkIndex);
        if (higher != null && higher.getKey() == chunkIndex + 1) {
            end = higher.getValue();
            completedRanges.remove(higher.getKey());
        }
        completedRanges.put(start, end);
        Map.Entry<Long, Long> next = completedRanges.firstEntry();
        while (next != null && next.getKey() == finishedChunks.get()) {
            finishedChunks.set(next.getValue() + 1);
            completedRanges.pollFirstEntry();
            next = completedRanges.firstEntry();
        }
        return finishedChunks.get();
    }

    private void autoSave() {
        if (AUTO_SAVE_INTERVAL <= 0) {
            return;
        }
        final long currentTime = System.currentTimeMillis();
        if (currentTime - lastAutomaticSave < AUTO_SAVE_INTERVAL) {
            return;
        }
        lastAutomaticSave = currentTime;
        chunky.getTaskLoader().saveTask(this, autoSaveCount, autoSaveTime);
        autoSaveCount = finishedChunks.get();
        autoSaveTime = getTotalTime();
    }

    @Override
    public void run() {
        final String poolThreadName = Thread.currentThread().getName();
        Thread.currentThread().setName(String.format("Chunky-%s Thread", selection.world().getName()));
        final int maxWorkingCount = MaxWorkingCount.get();
        final Semaphore working = new Semaphore(maxWorkingCount);
        final AtomicReference<Throwable> asyncFailure = new AtomicReference<>();
        RegionStatusReader regionStatusReader = null;
        try {
            try {
                chunky.getEventBus().call(new GenerationStartEvent(selection.world().getName(), selection.shape(), selection.centerX(), selection.centerZ(), selection.radiusX(), selection.radiusZ(), chunkIterator.name(), owner, continued));
                if (!chunkIterator.process()) {
                    stop(true);
                }
                final boolean forceLoadExistingChunks = chunky.getConfig().isForceLoadExistingChunks();
                regionStatusReader = !forceLoadExistingChunks ?
                        selection.world().getRegionDirectory().map(regionDirectory -> new RegionStatusReader(selection.world().getName(), regionDirectory, worldState)).orElse(null) :
                        null;
                final RegionStatusReader reader = regionStatusReader;
                startTime.set(System.currentTimeMillis());
                lastAutomaticSave = startTime.get();
                autoSaveCount = finishedChunks.get();
                autoSaveTime = getTotalTime();
                long chunkIndex = finishedChunks.get();
                while (!admission.isStopped() && chunkIterator.hasNext()) {
                    final ChunkCoordinate chunk = chunkIterator.next();
                    final long currentChunkIndex = chunkIndex++;
                    final int chunkCenterX = (chunk.x() << 4) + 8;
                    final int chunkCenterZ = (chunk.z() << 4) + 8;
                    if (!shape.isBounding(chunkCenterX, chunkCenterZ)) {
                        update(currentChunkIndex, chunk.x(), chunk.z(), false);
                        continue;
                    }
                    if (!forceLoadExistingChunks && worldState.isGenerated(chunk.x(), chunk.z())) {
                        update(currentChunkIndex, chunk.x(), chunk.z(), false);
                        continue;
                    }
                    try {
                        working.acquire();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        stop(admission.isCancelled());
                        break;
                    }
                    if (admission.isStopped()) {
                        working.release();
                        break;
                    }
                    final long rateWindow;
                    try {
                        rateWindow = rateLimiter.acquire(working, maxWorkingCount);
                    } catch (RuntimeException | Error failure) {
                        asyncFailure.compareAndSet(null, failure);
                        stop(false);
                        working.release();
                        break;
                    }
                    final AtomicBoolean released = new AtomicBoolean();
                    final Runnable release = () -> {
                        if (!released.compareAndSet(false, true)) {
                            return;
                        }
                        try {
                            rateLimiter.release(rateWindow);
                        } catch (Throwable failure) {
                            asyncFailure.compareAndSet(null, failure);
                            stop(false);
                        } finally {
                            working.release();
                        }
                    };
                    try {
                        final CompletableFuture<Boolean> isChunkGenerated;
                        if (forceLoadExistingChunks) {
                            isChunkGenerated = CompletableFuture.completedFuture(false);
                        } else if (reader != null) {
                            isChunkGenerated = reader.getState(chunk.x(), chunk.z())
                                    .thenCompose(state -> switch (state) {
                                        case GENERATED -> CompletableFuture.completedFuture(true);
                                        case INCOMPLETE -> CompletableFuture.completedFuture(false);
                                        case UNKNOWN -> selection.world().isChunkGenerated(chunk.x(), chunk.z());
                                    });
                        } else {
                            isChunkGenerated = selection.world().isChunkGenerated(chunk.x(), chunk.z());
                        }
                        isChunkGenerated
                                .thenCompose(generated -> {
                                    final TaskAdmission.Request<Void> request = admission.start(Boolean.TRUE.equals(generated),
                                            () -> selection.world().getChunkAtAsync(chunk.x(), chunk.z()));
                                    return request.future().thenApply(ignored -> request.admitted());
                                })
                                .whenComplete((admitted, throwable) -> {
                                    try {
                                        if (throwable != null) {
                                            asyncFailure.compareAndSet(null, throwable);
                                            stop(false);
                                        } else if (Boolean.TRUE.equals(admitted)) {
                                            update(currentChunkIndex, chunk.x(), chunk.z(), true);
                                        }
                                    } catch (Throwable failure) {
                                        asyncFailure.compareAndSet(null, failure);
                                        stop(false);
                                    } finally {
                                        release.run();
                                    }
                                });
                        autoSave();
                    } catch (RuntimeException | Error failure) {
                        asyncFailure.compareAndSet(null, failure);
                        stop(false);
                        release.run();
                        break;
                    }
                }
            } catch (RuntimeException | Error failure) {
                asyncFailure.compareAndSet(null, failure);
                stop(false);
            } finally {
                working.acquireUninterruptibly(maxWorkingCount);
                if (regionStatusReader != null) {
                    try {
                        regionStatusReader.close();
                    } catch (RuntimeException | Error failure) {
                        asyncFailure.compareAndSet(null, failure);
                        stop(false);
                    }
                }
            }
            final GenerationCompleteEvent.Reason reason;
            if (admission.isStopped()) {
                chunky.getServer().getConsole().sendMessagePrefixed(TranslationKey.TASK_STOPPED, selection.world().getName());
                reason = admission.isCancelled() ? GenerationCompleteEvent.Reason.CANCELLED : GenerationCompleteEvent.Reason.PAUSED;
            } else {
                stop(true);
                reason = GenerationCompleteEvent.Reason.COMPLETED;
            }
            final String world = selection.world().getName();
            final boolean finished;
            try {
                finished = chunky.beginGenerationTaskFinish(world, this, () -> chunky.getTaskLoader().saveTask(this));
            } catch (RuntimeException | Error saveFailure) {
                chunky.getServer().getConsole().sendMessagePrefixed(TranslationKey.TASK_SAVE_FAILED, world);
                return;
            }
            if (finished) {
                try {
                    try {
                        chunky.getEventBus().call(new GenerationTaskFinishEvent(this));
                    } catch (RuntimeException | Error eventFailure) {
                        asyncFailure.compareAndSet(null, eventFailure);
                    }
                    try {
                        chunky.getEventBus().call(createCompleteEvent(reason));
                    } catch (RuntimeException | Error eventFailure) {
                        asyncFailure.compareAndSet(null, eventFailure);
                    }
                } finally {
                    chunky.finishGenerationTaskEventsComplete(world);
                    chunky.releaseTaskProcessLockIfIdle();
                }
            } else {
                chunky.releaseTaskProcessLockIfIdle();
            }
            if (asyncFailure.get() != null) {
                chunky.getServer().getConsole().sendMessagePrefixed(TranslationKey.TASK_GENERATION_FAILED,
                        world, asyncFailure.get().getClass().getSimpleName());
            }
        } finally {
            Thread.currentThread().setName(poolThreadName);
        }
    }

    public GenerationCompleteEvent createCompleteEvent(final GenerationCompleteEvent.Reason reason) {
        final long chunks = GenerationCompleteEvent.Reason.COMPLETED.equals(reason) ? chunkIterator.total() : getCount();
        return new GenerationCompleteEvent(selection.world().getName(), selection.shape(), selection.centerX(), selection.centerZ(), selection.radiusX(), selection.radiusZ(), chunkIterator.name(), owner, chunks, getTotalTime(), reason);
    }

    public void stop(final boolean cancelled) {
        admission.stop(cancelled);
    }

    public Optional<String> getOwner() {
        return Optional.ofNullable(owner);
    }

    public void setOwner(final String owner) {
        this.owner = owner;
    }

    public Chunky getChunky() {
        return chunky;
    }

    public Selection getSelection() {
        return selection;
    }

    public long getCount() {
        return finishedChunks.get();
    }

    public ChunkIterator getChunkIterator() {
        return chunkIterator;
    }

    public RateLimiter getRateLimiter() {
        return rateLimiter;
    }

    public Shape getShape() {
        return shape;
    }

    public boolean isCancelled() {
        return admission.isCancelled();
    }

    public long getTotalTime() {
        return prevTime + (startTime.get() > 0 ? System.currentTimeMillis() - startTime.get() : 0);
    }

    public Progress getProgress() {
        return progress;
    }

    @SuppressWarnings("unused")
    public static final class Progress {
        private final String world;
        private long chunkCount;
        private boolean complete;
        private float percentComplete;
        private long hours, minutes, seconds;
        private double rate;
        private int chunkX, chunkZ;

        private Progress(final String world) {
            this.world = world;
        }

        public String getWorld() {
            return world;
        }

        public long getChunkCount() {
            return chunkCount;
        }

        public boolean isComplete() {
            return complete;
        }

        public float getPercentComplete() {
            return percentComplete;
        }

        public long getHours() {
            return hours;
        }

        public long getMinutes() {
            return minutes;
        }

        public long getSeconds() {
            return seconds;
        }

        public double getRate() {
            return rate;
        }

        public int getChunkX() {
            return chunkX;
        }

        public int getChunkZ() {
            return chunkZ;
        }

        public void sendUpdate(final Sender sender) {
            if (complete) {
                sender.sendMessagePrefixed(TranslationKey.TASK_DONE, world, chunkCount, String.format("%.2f", percentComplete), String.format("%01d", hours), String.format("%02d", minutes), String.format("%02d", seconds));
            } else {
                sender.sendMessagePrefixed(TranslationKey.TASK_UPDATE, world, chunkCount, String.format("%.2f", percentComplete), String.format("%01d", hours), String.format("%02d", minutes), String.format("%02d", seconds), String.format("%.1f", rate), chunkX, chunkZ);
            }
        }
    }
}
