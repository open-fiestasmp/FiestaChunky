package org.popcraft.chunky;

import org.popcraft.chunky.api.ChunkyAPI;
import org.popcraft.chunky.api.ChunkyAPIImpl;
import org.popcraft.chunky.command.CancelCommand;
import org.popcraft.chunky.command.CenterCommand;
import org.popcraft.chunky.command.ChunkyCommand;
import org.popcraft.chunky.command.CommandLiteral;
import org.popcraft.chunky.command.ConfirmCommand;
import org.popcraft.chunky.command.ContinueCommand;
import org.popcraft.chunky.command.CornersCommand;
import org.popcraft.chunky.command.DebugCommand;
import org.popcraft.chunky.command.HelpCommand;
import org.popcraft.chunky.command.LimitCommand;
import org.popcraft.chunky.command.PatternCommand;
import org.popcraft.chunky.command.PauseCommand;
import org.popcraft.chunky.command.ProgressCommand;
import org.popcraft.chunky.command.QuietCommand;
import org.popcraft.chunky.command.RadiusCommand;
import org.popcraft.chunky.command.ReloadCommand;
import org.popcraft.chunky.command.SelectionCommand;
import org.popcraft.chunky.command.ShapeCommand;
import org.popcraft.chunky.command.SilentCommand;
import org.popcraft.chunky.command.SpawnCommand;
import org.popcraft.chunky.command.StartCommand;
import org.popcraft.chunky.command.TrimCommand;
import org.popcraft.chunky.command.WorldBorderCommand;
import org.popcraft.chunky.command.WorldCommand;
import org.popcraft.chunky.event.EventBus;
import org.popcraft.chunky.platform.Config;
import org.popcraft.chunky.platform.Sender;
import org.popcraft.chunky.platform.Server;
import org.popcraft.chunky.platform.World;
import org.popcraft.chunky.util.Input;
import org.popcraft.chunky.util.PendingAction;
import org.popcraft.chunky.util.PlayerPauseTask;
import org.popcraft.chunky.util.RegionCache;
import org.popcraft.chunky.util.TaskAdmissionGate;
import org.popcraft.chunky.util.TaskLoader;
import org.popcraft.chunky.util.TaskLifecycle;
import org.popcraft.chunky.util.TaskProcessLock;
import org.popcraft.chunky.util.TaskLogger;
import org.popcraft.chunky.util.TaskScheduler;
import org.popcraft.chunky.util.TaskStart;
import org.popcraft.chunky.util.TranslationKey;
import org.popcraft.chunky.util.Translator;
import org.popcraft.chunky.util.Version;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

public class Chunky {
    private final Server server;
    private final Config config;
    private final TaskLoader taskLoader;
    private final EventBus eventBus;
    private final Selection.Builder selection;
    private final TaskScheduler scheduler = new TaskScheduler();
    private final TaskProcessLock taskProcessLock;
    private final TaskAdmissionGate taskAdmissionGate;
    private final ConcurrentMap<String, GenerationTask> generationTasks = new ConcurrentHashMap<>();
    private final Object taskLifecycleLock = new Object();
    private final TaskLifecycle taskLifecycle;
    private final ConcurrentMap<String, TrimCommand.Task> trimTasks = new ConcurrentHashMap<>();
    private final Map<String, PendingAction> pendingActions = new HashMap<>();
    private final RegionCache regionCache = new RegionCache();
    private final double limit;
    private final Version version;
    private final Map<String, ChunkyCommand> commands;
    private final ChunkyAPI api;
    private final PlayerPauseTask playerPauseTask;
    private boolean acceptingTasks = true;

    public Chunky(final Server server, final Config config) {
        this.server = server;
        this.config = config;
        this.taskLoader = new TaskLoader(this);
        try {
            this.taskProcessLock = new TaskProcessLock(taskLoader.getSavePath());
            this.taskAdmissionGate = new TaskAdmissionGate(config.getTaskAdmissionHoldFile());
        } catch (IOException e) {
            throw new UncheckedIOException("Could not initialize Chunky task locks", e);
        }
        this.taskLifecycle = new TaskLifecycle(taskLifecycleLock, taskAdmissionGate);
        if (taskAdmissionGate.isUnavailable()) {
            server.getConsole().sendMessagePrefixed(TranslationKey.FORMAT_TASK_ADMISSION_UNAVAILABLE);
        }
        this.eventBus = new EventBus();
        new TaskLogger(this).register(eventBus);
        this.selection = Selection.builder(this, server.getWorlds().get(0));
        this.limit = loadLimit().orElse(Double.MAX_VALUE);
        this.version = loadVersion();
        this.commands = loadCommands();
        this.api = new ChunkyAPIImpl(this);
        ChunkyProvider.register(this);
        this.playerPauseTask = new PlayerPauseTask(this);
        playerPauseTask.register(eventBus);
    }

    public void disable() {
        playerPauseTask.stop();
        synchronized (taskLifecycleLock) {
            acceptingTasks = false;
            generationTasks.values().forEach(generationTask -> generationTask.stop(false));
            trimTasks.values().forEach(trimTask -> trimTask.setCancelled(true));
        }
        try {
            taskLoader.saveTasks();
        } finally {
            releaseTaskProcessLockIfIdle();
            taskAdmissionGate.close();
            ChunkyProvider.unregister();
        }
    }

    public TaskStart.Result startGenerationTask(final GenerationTask task) {
        return startGenerationTask(task, false);
    }

    public TaskStart.Result startGenerationTask(final GenerationTask task, final boolean replaceSavedTask) {
        synchronized (taskLifecycleLock) {
            if (!acceptingTasks) {
                return TaskStart.Result.SHUTTING_DOWN;
            }
            final String world = task.getSelection().world().getName();
            if (!taskProcessLock.tryAcquire()) {
                return TaskStart.Result.BUSY;
            }
            try {
                if (!taskLoader.reload()) {
                    return TaskStart.Result.LOAD_FAILED;
                }
                final boolean savedTaskExists = taskLoader.loadTask(task.getSelection().world())
                        .filter(savedTask -> !savedTask.isCancelled())
                        .isPresent();
                return taskLifecycle.submit(generationTasks, trimTasks, world, task, savedTaskExists,
                        replaceSavedTask, scheduler::runTask);
            } finally {
                releaseTaskProcessLockIfIdle();
            }
        }
    }

    public TaskStart.Result continueGenerationTask(final World world) {
        synchronized (taskLifecycleLock) {
            if (!acceptingTasks) {
                return TaskStart.Result.SHUTTING_DOWN;
            }
            final String worldName = world.getName();
            if (!taskProcessLock.tryAcquire()) {
                return TaskStart.Result.BUSY;
            }
            try {
                if (!taskLoader.reload()) {
                    return TaskStart.Result.LOAD_FAILED;
                }
                final GenerationTask task = taskLoader.loadTask(world).orElse(null);
                if (task == null) {
                    return TaskStart.Result.NO_TASK;
                }
                if (task.isCancelled()) {
                    return TaskStart.Result.CANCELLED_TASK;
                }
                return taskLifecycle.submit(generationTasks, trimTasks, worldName, task, scheduler::runTask);
            } finally {
                releaseTaskProcessLockIfIdle();
            }
        }
    }

    public boolean beginGenerationTaskFinish(final String world, final GenerationTask task, final Runnable save) {
        return taskLifecycle.beginFinish(generationTasks, world, task, save);
    }

    public void finishGenerationTaskEventsComplete(final String world) {
        taskLifecycle.finishEventsComplete(world);
    }

    public boolean updateTaskRateLimit(final World world, final int limit) {
        synchronized (taskLifecycleLock) {
            final GenerationTask generationTask = generationTasks.get(world.getName());
            if (generationTask != null) {
                generationTask.getRateLimiter().setLimit(limit);
                return true;
            }
            if (!taskProcessLock.tryAcquire()) {
                return false;
            }
            try {
                if (!taskLoader.reload()) {
                    return false;
                }
                final Optional<GenerationTask> savedTask = taskLoader.loadTask(world);
                if (savedTask.isPresent() && !savedTask.get().isCancelled()) {
                    savedTask.get().getRateLimiter().setLimit(limit);
                    taskLoader.saveTask(savedTask.get());
                }
                return true;
            } finally {
                releaseTaskProcessLockIfIdle();
            }
        }
    }

    public boolean stopGenerationTask(final String world, final boolean cancelled) {
        synchronized (taskLifecycleLock) {
            final GenerationTask task = generationTasks.get(world);
            if (task == null) {
                return false;
            }
            task.stop(cancelled);
            return true;
        }
    }

    public void cancelGenerationTask(final World world) {
        synchronized (taskLifecycleLock) {
            final GenerationTask task = generationTasks.get(world.getName());
            if (task != null) {
                task.stop(true);
                return;
            }
            if (!taskProcessLock.tryAcquire()) {
                return;
            }
            try {
                if (taskLoader.reload()) {
                    taskLoader.cancelTask(world);
                }
            } finally {
                releaseTaskProcessLockIfIdle();
            }
        }
    }

    public boolean cancelAllGenerationTasks() {
        synchronized (taskLifecycleLock) {
            generationTasks.values().forEach(generationTask -> generationTask.stop(true));
            if (!taskProcessLock.tryAcquire()) {
                return false;
            }
            try {
                if (!taskLoader.reload()) {
                    return false;
                }
                taskLoader.cancelTasks();
                return true;
            } finally {
                releaseTaskProcessLockIfIdle();
            }
        }
    }

    public boolean cancelTasks(final World world) {
        synchronized (taskLifecycleLock) {
            final GenerationTask generationTask = generationTasks.get(world.getName());
            if (generationTask != null) {
                generationTask.stop(true);
            }
            final TrimCommand.Task trimTask = trimTasks.get(world.getName());
            if (trimTask != null) {
                trimTask.setCancelled(true);
            }
            if (generationTask == null) {
                if (!taskProcessLock.tryAcquire()) {
                    return false;
                }
                try {
                    if (!taskLoader.reload()) {
                        return false;
                    }
                    taskLoader.cancelTask(world);
                } finally {
                    releaseTaskProcessLockIfIdle();
                }
            }
            return true;
        }
    }

    public boolean cancelAllTasks() {
        synchronized (taskLifecycleLock) {
            generationTasks.values().forEach(generationTask -> generationTask.stop(true));
            trimTasks.values().forEach(trimTask -> trimTask.setCancelled(true));
            if (!taskProcessLock.tryAcquire()) {
                return false;
            }
            try {
                if (!taskLoader.reload()) {
                    return false;
                }
                taskLoader.cancelTasks();
                return true;
            } finally {
                releaseTaskProcessLockIfIdle();
            }
        }
    }

    public List<String> pauseAllGenerationTasks() {
        synchronized (taskLifecycleLock) {
            final List<String> worlds = new ArrayList<>();
            for (final GenerationTask task : generationTasks.values()) {
                task.stop(false);
                worlds.add(task.getSelection().world().getName());
            }
            return worlds;
        }
    }

    public TaskStart.Result startTrimTask(final String world, final TrimCommand.Task task, final Runnable action) {
        synchronized (taskLifecycleLock) {
            if (!acceptingTasks) {
                return TaskStart.Result.SHUTTING_DOWN;
            }
            if (!taskProcessLock.tryAcquire()) {
                return TaskStart.Result.BUSY;
            }
            try {
                return taskLifecycle.submit(trimTasks, generationTasks, world, task, ignored -> scheduler.runTask(action));
            } finally {
                releaseTaskProcessLockIfIdle();
            }
        }
    }

    public void finishTrimTask(final String world, final TrimCommand.Task task) {
        synchronized (taskLifecycleLock) {
            trimTasks.remove(world, task);
            releaseTaskProcessLockIfIdle();
        }
    }

    public void releaseTaskProcessLockIfIdle() {
        synchronized (taskLifecycleLock) {
            if (generationTasks.isEmpty() && trimTasks.isEmpty() && !taskLifecycle.hasFinishingTasks()) {
                taskProcessLock.release();
                if (!acceptingTasks) {
                    taskProcessLock.close();
                }
            }
        }
    }

    public boolean reloadTasks() {
        synchronized (taskLifecycleLock) {
            if (!acceptingTasks || !generationTasks.isEmpty() || !trimTasks.isEmpty() || taskLifecycle.hasFinishingTasks()) {
                return false;
            }
            if (!taskProcessLock.tryAcquire()) {
                return false;
            }
            try {
                return taskLoader.reload();
            } finally {
                releaseTaskProcessLockIfIdle();
            }
        }
    }

    private Optional<Double> loadLimit() {
        final Path limitFile = config.getDirectory().resolve(".chunky.properties");
        try (final InputStream input = Files.newInputStream(limitFile)) {
            final Properties properties = new Properties();
            properties.load(input);
            return Input.tryDouble(properties.getProperty("radius-limit"));
        } catch (IOException e) {
            return Optional.empty();
        }
    }

    private Version loadVersion() {
        try (final InputStream input = getClass().getClassLoader().getResourceAsStream("version.properties")) {
            final Properties properties = new Properties();
            properties.load(input);
            return new Version(properties.getProperty("version"));
        } catch (IOException e) {
            return Version.INVALID;
        }
    }

    private Map<String, ChunkyCommand> loadCommands() {
        final Map<String, ChunkyCommand> commandMap = new HashMap<>();
        commandMap.put(CommandLiteral.CANCEL, new CancelCommand(this));
        commandMap.put(CommandLiteral.CENTER, new CenterCommand(this));
        commandMap.put(CommandLiteral.CONFIRM, new ConfirmCommand(this));
        commandMap.put(CommandLiteral.CONTINUE, new ContinueCommand(this));
        commandMap.put(CommandLiteral.CORNERS, new CornersCommand(this));
        commandMap.put(CommandLiteral.DEBUG, new DebugCommand(this));
        commandMap.put(CommandLiteral.HELP, new HelpCommand(this));
        commandMap.put(CommandLiteral.LIMIT, new LimitCommand(this));
        commandMap.put(CommandLiteral.PATTERN, new PatternCommand(this));
        commandMap.put(CommandLiteral.PAUSE, new PauseCommand(this));
        commandMap.put(CommandLiteral.PROGRESS, new ProgressCommand(this));
        commandMap.put(CommandLiteral.QUIET, new QuietCommand(this));
        commandMap.put(CommandLiteral.RADIUS, new RadiusCommand(this));
        commandMap.put(CommandLiteral.RELOAD, new ReloadCommand(this));
        commandMap.put(CommandLiteral.SELECTION, new SelectionCommand(this));
        commandMap.put(CommandLiteral.SHAPE, new ShapeCommand(this));
        commandMap.put(CommandLiteral.SILENT, new SilentCommand(this));
        commandMap.put(CommandLiteral.SPAWN, new SpawnCommand(this));
        commandMap.put(CommandLiteral.START, new StartCommand(this));
        commandMap.put(CommandLiteral.TRIM, new TrimCommand(this));
        commandMap.put(CommandLiteral.WORLDBORDER, new WorldBorderCommand(this));
        commandMap.put(CommandLiteral.WORLD, new WorldCommand(this));
        return commandMap;
    }

    public TaskScheduler getScheduler() {
        return scheduler;
    }

    public Server getServer() {
        return server;
    }

    public Config getConfig() {
        return config;
    }

    public TaskLoader getTaskLoader() {
        return taskLoader;
    }

    public Path getTaskProcessLockPath() {
        return taskProcessLock.getLockPath();
    }

    public EventBus getEventBus() {
        return eventBus;
    }

    public ConcurrentMap<String, GenerationTask> getGenerationTasks() {
        return generationTasks;
    }

    public ConcurrentMap<String, TrimCommand.Task> getTrimTasks() {
        return trimTasks;
    }

    public boolean hasFinishingTasks() {
        return taskLifecycle.hasFinishingTasks();
    }

    public Map<String, ChunkyCommand> getCommands() {
        return commands;
    }

    public Selection.Builder getSelection() {
        return selection;
    }

    public Optional<Runnable> getPendingAction(final Sender sender) {
        pendingActions.values().removeIf(PendingAction::hasExpired);
        final PendingAction pendingAction = pendingActions.remove(sender.getName());
        return Optional.ofNullable(pendingAction).map(PendingAction::getAction);
    }

    public void setPendingAction(final Sender sender, final Runnable action) {
        pendingActions.put(sender.getName(), new PendingAction(action));
    }

    public void setLanguage(final String language) {
        Translator.setLanguage(language);
    }

    public RegionCache getRegionCache() {
        return regionCache;
    }

    public double getLimit() {
        return limit;
    }

    public Version getVersion() {
        return version;
    }

    public ChunkyAPI getApi() {
        return api;
    }
}
