package org.popcraft.chunky;

import org.junit.Test;
import org.popcraft.chunky.iterator.PatternType;
import org.popcraft.chunky.platform.Border;
import org.popcraft.chunky.platform.Config;
import org.popcraft.chunky.platform.Player;
import org.popcraft.chunky.platform.Sender;
import org.popcraft.chunky.platform.Server;
import org.popcraft.chunky.platform.World;
import org.popcraft.chunky.platform.util.Location;
import org.popcraft.chunky.util.ChunkCoordinate;
import org.popcraft.chunky.util.Parameter;
import org.popcraft.chunky.util.TaskProcessLock;
import org.popcraft.chunky.util.TaskStart;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class ChunkyRateLimitTest {
    @Test
    public void savedRateLimitUpdateReloadsLatestProgress() throws Exception {
        try (final Fixture fixture = new Fixture()) {
            fixture.saveTask(8);
            final Path taskFile = fixture.taskFile();
            final Properties properties = load(taskFile);
            properties.setProperty("chunks", "1234");
            properties.setProperty("time", "5678");
            try (final var output = Files.newOutputStream(taskFile)) {
                properties.store(output, null);
            }

            assertTrue(fixture.chunky.updateTaskRateLimit(fixture.world, 77));

            final Properties updated = load(taskFile);
            assertEquals("77", updated.getProperty("rate-limit"));
            assertEquals("1234", updated.getProperty("chunks"));
            assertEquals("5678", updated.getProperty("time"));
        }
    }

    @Test
    public void savedRateLimitUpdateLeavesFileUntouchedWhenTaskLockIsBusy() throws Exception {
        try (final Fixture fixture = new Fixture()) {
            fixture.saveTask(8);
            final Path taskFile = fixture.taskFile();
            final byte[] before = Files.readAllBytes(taskFile);
            try (final TaskProcessLock otherLock = new TaskProcessLock(fixture.taskDirectory())) {
                assertTrue(otherLock.tryAcquire());
                assertFalse(fixture.chunky.updateTaskRateLimit(fixture.world, 77));
                assertArrayEquals(before, Files.readAllBytes(taskFile));
            }
        }
    }

    @Test(timeout = 5000)
    public void savedTaskContinuesGeneratingAfterReload() throws Exception {
        try (final Fixture fixture = new Fixture()) {
            final Selection selection = selection(fixture);
            final GenerationTask task = new GenerationTask(fixture.chunky, selection);
            task.getRateLimiter().setLimit(1);
            fixture.chunky.getTaskLoader().saveTask(task, 0, 0);

            assertEquals(TaskStart.Result.STARTED, fixture.chunky.continueGenerationTask(fixture.world));
            assertTrue(fixture.world.chunkRequested.await(3, TimeUnit.SECONDS));

            fixture.chunky.stopGenerationTask(fixture.world.getName(), false);
            final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
            while (fixture.chunky.getGenerationTasks().containsKey(fixture.world.getName())
                    && System.nanoTime() < deadline) {
                Thread.sleep(10);
            }
            assertFalse(fixture.chunky.getGenerationTasks().containsKey(fixture.world.getName()));
        }
    }

    @Test(timeout = 5000)
    public void pausedTaskDoesNotCountChunkWhoseGenerationWasNeverAdmitted() throws Exception {
        final CompletableFuture<Boolean> chunkGenerated = new CompletableFuture<>();
        try (final Fixture fixture = new Fixture(chunkGenerated)) {
            assertStoppedBeforeChunkAdmission(fixture, false);
        }
    }

    @Test(timeout = 5000)
    public void cancelledTaskDoesNotCountChunkWhoseGenerationWasNeverAdmitted() throws Exception {
        final CompletableFuture<Boolean> chunkGenerated = new CompletableFuture<>();
        try (final Fixture fixture = new Fixture(chunkGenerated)) {
            assertStoppedBeforeChunkAdmission(fixture, true);
        }
    }

    @Test(timeout = 5000)
    public void pauseKeepsProgressForChunkGenerationAlreadyAdmitted() throws Exception {
        final CompletableFuture<Void> generation = new CompletableFuture<>();
        try (final Fixture fixture = new Fixture(CompletableFuture.completedFuture(false), generation)) {
            final Selection selection = selection(fixture, 0);

            assertEquals(TaskStart.Result.STARTED,
                    fixture.chunky.startGenerationTask(new GenerationTask(fixture.chunky, selection)));
            assertTrue(fixture.world.chunkRequested.await(1, TimeUnit.SECONDS));
            assertTrue(fixture.chunky.stopGenerationTask(fixture.world.getName(), false));

            generation.complete(null);
            awaitTaskFinish(fixture);

            assertEquals("1", load(fixture.taskFile()).getProperty("chunks"));
        }
    }

    @Test(timeout = 5000)
    public void pauseSavesOnlyContiguousProgressWhenChunkChecksFinishOutOfOrder() throws Exception {
        try (final Fixture fixture = new Fixture(new CompletableFuture<>(), CompletableFuture.completedFuture(null), true, 8)) {
            final Selection selection = selection(fixture);
            assertEquals(TaskStart.Result.STARTED,
                    fixture.chunky.startGenerationTask(new GenerationTask(fixture.chunky, selection)));
            assertTrue(fixture.world.chunkCheckRequested.await(1, TimeUnit.SECONDS));
            assertTrue(fixture.world.generationRequests.await(1, TimeUnit.SECONDS));

            final ChunkCoordinate firstChunk = fixture.world.checkedChunks.get(0);
            assertTrue(fixture.chunky.stopGenerationTask(fixture.world.getName(), false));
            fixture.world.chunkGenerated.complete(false);
            awaitTaskFinish(fixture);

            final Properties saved = load(fixture.taskFile());
            assertEquals("0", saved.getProperty("chunks"));
            assertEquals("1", saved.getProperty("progress-version"));

            assertEquals(TaskStart.Result.STARTED, fixture.chunky.continueGenerationTask(fixture.world));
            assertTrue(fixture.world.resumedChunkCheck.await(1, TimeUnit.SECONDS));
            assertEquals(firstChunk, fixture.world.checkedChunks.get(9));
            awaitTaskFinish(fixture);
        }
    }

    @Test
    public void legacySavedProgressRestartsFromTheBeginning() throws Exception {
        try (final Fixture fixture = new Fixture()) {
            fixture.saveTask(8);
            final Properties properties = load(fixture.taskFile());
            properties.setProperty("chunks", "8");
            properties.setProperty("time", "5678");
            properties.remove("progress-version");
            try (final var output = Files.newOutputStream(fixture.taskFile())) {
                properties.store(output, null);
            }

            assertTrue(fixture.chunky.getTaskLoader().reload());
            final GenerationTask task = fixture.chunky.getTaskLoader().loadTask(fixture.world).orElseThrow();
            assertEquals(0, task.getCount());
            assertEquals(0, task.getTotalTime());
        }
    }

    private static void assertStoppedBeforeChunkAdmission(final Fixture fixture, final boolean cancelled) throws Exception {
        final Selection selection = selection(fixture);

        assertEquals(TaskStart.Result.STARTED,
                fixture.chunky.startGenerationTask(new GenerationTask(fixture.chunky, selection)));
        assertTrue(fixture.world.chunkCheckRequested.await(1, TimeUnit.SECONDS));
        assertTrue(fixture.chunky.stopGenerationTask(fixture.world.getName(), cancelled));

        fixture.world.chunkGenerated.complete(false);
        awaitTaskFinish(fixture);

        assertFalse(fixture.world.generationRequested.get());
        final Properties task = load(fixture.taskFile());
        assertEquals("0", task.getProperty("chunks"));
        assertEquals(String.valueOf(cancelled), task.getProperty("cancelled"));
    }

    private static void awaitTaskFinish(final Fixture fixture) throws InterruptedException {
        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
        while (fixture.chunky.getGenerationTasks().containsKey(fixture.world.getName())
                && System.nanoTime() < deadline) {
            Thread.sleep(10);
        }
        assertFalse(fixture.chunky.getGenerationTasks().containsKey(fixture.world.getName()));
    }

    private static Selection selection(final Fixture fixture) {
        return selection(fixture, 16);
    }

    private static Selection selection(final Fixture fixture, final double radius) {
        return Selection.builder(fixture.chunky, fixture.world)
                .radiusX(radius)
                .radiusZ(radius)
                .pattern(Parameter.of(PatternType.STRIP))
                .shape("rectangle")
                .build();
    }

    private static Properties load(final Path path) throws IOException {
        final Properties properties = new Properties();
        try (final var input = Files.newInputStream(path)) {
            properties.load(input);
        }
        return properties;
    }

    private static final class Fixture implements AutoCloseable {
        private final Path directory;
        private final TestWorld world;
        private final Chunky chunky;

        private Fixture() throws IOException {
            this(CompletableFuture.completedFuture(false), CompletableFuture.completedFuture(null), false, 1);
        }

        private Fixture(final CompletableFuture<Boolean> chunkGenerated) throws IOException {
            this(chunkGenerated, CompletableFuture.completedFuture(null), false, 1);
        }

        private Fixture(final CompletableFuture<Boolean> chunkGenerated, final CompletableFuture<Void> generation) throws IOException {
            this(chunkGenerated, generation, false, 1);
        }

        private Fixture(final CompletableFuture<Boolean> chunkGenerated, final CompletableFuture<Void> generation,
                        final boolean firstCheckOnly, final int expectedGenerationRequests) throws IOException {
            directory = Files.createTempDirectory("chunky-rate-limit-");
            world = new TestWorld(directory, chunkGenerated, generation, firstCheckOnly, expectedGenerationRequests);
            final TestConfig config = new TestConfig(directory);
            chunky = new Chunky(new TestServer(world, config), config);
        }

        private void saveTask(final int limit) {
            final GenerationTask task = new GenerationTask(chunky, Selection.builder(chunky, world).build());
            task.getRateLimiter().setLimit(limit);
            chunky.getTaskLoader().saveTask(task, 12, 34);
        }

        private Path taskDirectory() {
            return chunky.getTaskLoader().getSavePath();
        }

        private Path taskFile() {
            return taskDirectory().resolve("world.properties");
        }

        @Override
        public void close() throws IOException {
            chunky.disable();
            try (final var paths = Files.walk(directory)) {
                for (final Path path : paths.sorted(Comparator.reverseOrder()).toList()) {
                    Files.deleteIfExists(path);
                }
            }
        }
    }

    private record TestConfig(Path getDirectory) implements Config {
        @Override public int getVersion() { return 0; }
        @Override public String getLanguage() { return "en"; }
        @Override public boolean getContinueOnRestart() { return false; }
        @Override public boolean isForceLoadExistingChunks() { return false; }
        @Override public boolean isSilent() { return true; }
        @Override public void setSilent(final boolean silent) { }
        @Override public int getUpdateInterval() { return 30; }
        @Override public void setUpdateInterval(final int updateInterval) { }
        @Override public int getPlayerPauseCount() { return 0; }
        @Override public void reload() { }
    }

    private record TestServer(TestWorld world, Config config) implements Server {
        @Override public Map<String, org.popcraft.chunky.integration.Integration> getIntegrations() { return Map.of(); }
        @Override public Optional<World> getWorld(final String name) { return world.getName().equals(name) ? Optional.of(world) : Optional.empty(); }
        @Override public List<World> getWorlds() { return List.of(world); }
        @Override public int getMaxWorldSize() { return 29_999_984; }
        @Override public Sender getConsole() { return new TestSender(); }
        @Override public java.util.Collection<Player> getPlayers() { return List.of(); }
        @Override public Optional<Player> getPlayer(final String name) { return Optional.empty(); }
        @Override public Config getConfig() { return config; }
    }

    private static final class TestWorld implements World {
        private final Path directory;
        private final CompletableFuture<Boolean> chunkGenerated;
        private final CompletableFuture<Void> generation;
        private final CountDownLatch chunkCheckRequested = new CountDownLatch(1);
        private final CountDownLatch chunkRequested = new CountDownLatch(1);
        private final CountDownLatch generationRequests;
        private final CountDownLatch resumedChunkCheck = new CountDownLatch(1);
        private final boolean firstCheckOnly;
        private final AtomicInteger chunkCheckCount = new AtomicInteger();
        private final List<ChunkCoordinate> checkedChunks = new CopyOnWriteArrayList<>();
        private final AtomicBoolean generationRequested = new AtomicBoolean();

        private TestWorld(final Path directory, final CompletableFuture<Boolean> chunkGenerated,
                          final CompletableFuture<Void> generation, final boolean firstCheckOnly,
                          final int expectedGenerationRequests) {
            this.directory = directory;
            this.chunkGenerated = chunkGenerated;
            this.generation = generation;
            this.firstCheckOnly = firstCheckOnly;
            this.generationRequests = new CountDownLatch(expectedGenerationRequests);
        }

        @Override public String getName() { return "world"; }
        @Override public String getKey() { return "minecraft:overworld"; }
        @Override public CompletableFuture<Boolean> isChunkGenerated(final int x, final int z) {
            final int check = chunkCheckCount.getAndIncrement();
            checkedChunks.add(new ChunkCoordinate(x, z));
            if (check == 0) {
                chunkCheckRequested.countDown();
                return chunkGenerated;
            }
            if (check == 9) {
                resumedChunkCheck.countDown();
            }
            return firstCheckOnly ? CompletableFuture.completedFuture(false) : chunkGenerated;
        }
        @Override public CompletableFuture<Void> getChunkAtAsync(final int x, final int z) {
            generationRequested.set(true);
            chunkRequested.countDown();
            generationRequests.countDown();
            return generation;
        }
        @Override public UUID getUUID() { return new UUID(0, 0); }
        @Override public int getSeaLevel() { return 63; }
        @Override public Location getSpawn() { return null; }
        @Override public Border getWorldBorder() { return null; }
        @Override public int getElevation(final int x, final int z) { return 64; }
        @Override public int getMaxElevation() { return 320; }
        @Override public void playEffect(final Player player, final String effect) { }
        @Override public void playSound(final Player player, final String sound) { }
        @Override public Optional<Path> getDirectory(final String name) { return Optional.of(directory.resolve(name)); }
    }

    private static final class TestSender implements Sender {
        @Override public boolean isPlayer() { return false; }
        @Override public String getName() { return "console"; }
        @Override public World getWorld() { return null; }
        @Override public Location getLocation() { return null; }
        @Override public boolean hasPermission(final String permission) { return true; }
        @Override public void sendMessage(final String key, final boolean prefixed, final Object... args) { }
    }
}
