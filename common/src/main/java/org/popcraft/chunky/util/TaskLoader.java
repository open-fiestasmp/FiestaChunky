package org.popcraft.chunky.util;

import org.popcraft.chunky.Chunky;
import org.popcraft.chunky.GenerationTask;
import org.popcraft.chunky.Selection;
import org.popcraft.chunky.api.event.task.GenerationCompleteEvent;
import org.popcraft.chunky.iterator.PatternType;
import org.popcraft.chunky.platform.World;
import org.popcraft.chunky.shape.ShapeType;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Stream;

public class TaskLoader {
    private final Chunky chunky;
    private final Path savePath;
    private final Map<String, Properties> tasks = new ConcurrentHashMap<>();

    public TaskLoader(final Chunky chunky) {
        this.chunky = chunky;
        this.savePath = chunky.getConfig().getDataDirectory().resolve("tasks");
        reload();
    }

    public synchronized boolean reload() {
        final Map<String, Properties> loadedTasks = new HashMap<>();
        try {
            Files.createDirectories(savePath);
        } catch (IOException e) {
            e.printStackTrace();
            return false;
        }
        try (final Stream<Path> taskWalker = Files.walk(savePath)) {
            taskWalker.forEach(task -> {
                if (task.getFileName().toString().endsWith(".properties")) {
                    try (final InputStream input = Files.newInputStream(task)) {
                        final Properties properties = new Properties();
                        properties.load(input);
                        final String world = properties.getProperty("world");
                        if (world != null) {
                            loadedTasks.put(world, properties);
                        }
                    } catch (IOException e) {
                        throw new UncheckedIOException(e);
                    }
                }
            });
            tasks.clear();
            tasks.putAll(loadedTasks);
        } catch (IOException e) {
            e.printStackTrace();
            return false;
        } catch (UncheckedIOException | IllegalArgumentException e) {
            e.printStackTrace();
            return false;
        }
        return true;
    }

    public synchronized Optional<GenerationTask> loadTask(final World world) {
        final Properties task = getTask(world);
        if (task == null) {
            return Optional.empty();
        }
        final boolean cancelled = Input.tryBoolean(task.getProperty(TaskProperty.CANCELLED.key())).orElse(false);
        final double centerX = Input.tryDouble(task.getProperty(TaskProperty.CENTER_X.key())).orElse(Selection.DEFAULT_CENTER_X);
        final double centerZ = Input.tryDouble(task.getProperty(TaskProperty.CENTER_Z.key())).orElse(Selection.DEFAULT_CENTER_Z);
        final double radiusX = Input.tryDouble(task.getProperty(TaskProperty.RADIUS_X.key())).orElse(Selection.DEFAULT_RADIUS);
        final double radiusZ = Input.tryDouble(task.getProperty(TaskProperty.RADIUS_Z.key())).orElse(radiusX);
        final String pattern = task.getProperty(TaskProperty.PATTERN.key(), PatternType.REGION);
        final String file = task.getProperty(TaskProperty.CSV.key());
        final String shape = task.getProperty(TaskProperty.SHAPE.key(), ShapeType.SQUARE);
        final int rateLimit = Input.tryInteger(task.getProperty(TaskProperty.RATE_LIMIT.key())).orElse(0);
        final Selection.Builder selection = Selection.builder(chunky, world)
                .centerX(centerX)
                .centerZ(centerZ)
                .radiusX(radiusX)
                .radiusZ(radiusZ)
                .pattern(Parameter.of(pattern, file))
                .shape(shape)
                .rateLimit(rateLimit);
        final boolean currentProgress = "1".equals(task.getProperty(TaskProperty.PROGRESS_VERSION.key()));
        final long chunks = currentProgress ? Input.tryLong(task.getProperty(TaskProperty.CHUNKS.key())).orElse(0L) : 0L;
        final long time = currentProgress ? Input.tryLong(task.getProperty(TaskProperty.TIME.key())).orElse(0L) : 0L;
        final GenerationTask generationTask = new GenerationTask(chunky, selection.build(), chunks, time, cancelled);
        generationTask.setOwner(task.getProperty(TaskProperty.OWNER.key()));
        return Optional.of(generationTask);
    }

    private Properties getTask(final World world) {
        final Properties task = tasks.get(world.getName());
        if (task != null) {
            return task;
        }
        for (final Map.Entry<String, Properties> entry : tasks.entrySet()) {
            final Optional<World> taskWorld = chunky.getServer().getWorld(entry.getKey());
            if (taskWorld.isPresent() && taskWorld.get().getName().equals(world.getName())) {
                return entry.getValue();
            }
        }
        return null;
    }

    public synchronized List<GenerationTask> loadTasks() {
        final List<GenerationTask> generationTasks = new ArrayList<>();
        for (final World world : chunky.getServer().getWorlds()) {
            loadTask(world).ifPresent(generationTasks::add);
        }
        return generationTasks;
    }

    public synchronized void saveTask(final GenerationTask task) {
        saveTask(task, task.getCount(), task.getTotalTime());
    }

    public synchronized void saveTask(final GenerationTask task, final long count, final long time) {
        final Selection selection = task.getSelection();
        final String world = selection.world().getName();
        final Properties properties = new Properties();
        properties.putAll(tasks.getOrDefault(world, new Properties()));
        properties.setProperty(TaskProperty.WORLD.key(), world);
        task.getOwner().ifPresent(owner -> properties.setProperty(TaskProperty.OWNER.key(), owner));
        properties.setProperty(TaskProperty.CANCELLED.key(), String.valueOf(task.isCancelled()));
        properties.setProperty(TaskProperty.CENTER_X.key(), String.valueOf(selection.centerX()));
        properties.setProperty(TaskProperty.CENTER_Z.key(), String.valueOf(selection.centerZ()));
        properties.setProperty(TaskProperty.RADIUS_X.key(), String.valueOf(selection.radiusX()));
        final String shape = task.getShape().name();
        if (ShapeType.RECTANGLE.equals(shape) || ShapeType.ELLIPSE.equals(shape)) {
            properties.setProperty(TaskProperty.RADIUS_Z.key(), String.valueOf(selection.radiusZ()));
        }
        final Parameter pattern = Parameter.of(task.getChunkIterator().name());
        properties.setProperty(TaskProperty.PATTERN.key(), pattern.getType());
        if (PatternType.CSV.equals(pattern.getType())) {
            pattern.getValue().ifPresent(file -> properties.setProperty(TaskProperty.CSV.key(), file));
        }
        properties.setProperty(TaskProperty.SHAPE.key(), shape);
        properties.setProperty(TaskProperty.RATE_LIMIT.key(), String.valueOf(task.getRateLimiter().getLimit()));
        properties.setProperty(TaskProperty.PROGRESS_VERSION.key(), "1");
        properties.setProperty(TaskProperty.CHUNKS.key(), String.valueOf(count));
        properties.setProperty(TaskProperty.TIME.key(), String.valueOf(time));
        writeTask(world, properties);
        tasks.put(world, properties);
    }

    public synchronized void saveTasks() {
        for (final GenerationTask task : chunky.getGenerationTasks().values()) {
            saveTask(task);
        }
    }

    public synchronized void cancelTask(final World world) {
        final GenerationTask activeTask = chunky.getGenerationTasks().get(world.getName());
        if (activeTask != null) {
            activeTask.stop(true);
            return;
        }
        loadTask(world).ifPresent(generationTask -> {
            final boolean paused = !generationTask.isCancelled();
            generationTask.stop(true);
            saveTask(generationTask);
            if (paused) {
                chunky.getEventBus().call(generationTask.createCompleteEvent(GenerationCompleteEvent.Reason.CANCELLED));
            }
        });
    }

    public synchronized void cancelTasks() {
        loadTasks().forEach(generationTask -> cancelTask(generationTask.getSelection().world()));
    }

    public Path getSavePath() {
        return savePath;
    }

    private void writeTask(final String world, final Properties properties) {
        final String taskFileName = world.replace(':', '/') + ".properties";
        final Path taskPath = savePath.resolve(taskFileName);
        Path temporaryPath = null;
        try {
            Files.createDirectories(taskPath.getParent());
            temporaryPath = Files.createTempFile(taskPath.getParent(), ".chunky-task-", ".tmp");
            try (final OutputStream output = Files.newOutputStream(temporaryPath)) {
                properties.store(output, null);
            }
            try {
                Files.move(temporaryPath, taskPath, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            } catch (AtomicMoveNotSupportedException e) {
                Files.move(temporaryPath, taskPath, StandardCopyOption.REPLACE_EXISTING);
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        } finally {
            if (temporaryPath != null) {
                try {
                    Files.deleteIfExists(temporaryPath);
                } catch (IOException ignored) {
                }
            }
        }
    }

    private enum TaskProperty {
        WORLD("world"),
        OWNER("owner"),
        CANCELLED("cancelled"),
        CENTER_X("center-x"),
        CENTER_Z("center-z"),
        RADIUS_X("radius"),
        RADIUS_Z("radius-z"),
        SHAPE("shape"),
        PATTERN("pattern"),
        CSV("csv"),
        RATE_LIMIT("rate-limit"),
        PROGRESS_VERSION("progress-version"),
        CHUNKS("chunks"),
        TIME("time");

        private final String key;

        TaskProperty(final String key) {
            this.key = key;
        }

        public String key() {
            return key;
        }
    }
}
