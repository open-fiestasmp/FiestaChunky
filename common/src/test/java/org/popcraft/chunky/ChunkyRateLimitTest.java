package org.popcraft.chunky;

import org.junit.Test;
import org.popcraft.chunky.platform.Border;
import org.popcraft.chunky.platform.Config;
import org.popcraft.chunky.platform.Player;
import org.popcraft.chunky.platform.Sender;
import org.popcraft.chunky.platform.Server;
import org.popcraft.chunky.platform.World;
import org.popcraft.chunky.platform.util.Location;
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
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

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
            final Selection selection = Selection.builder(fixture.chunky, fixture.world)
                    .radiusX(16)
                    .shape("square")
                    .build();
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
            final Selection selection = Selection.builder(fixture.chunky, fixture.world)
                    .radiusX(16)
                    .shape("square")
                    .build();

            assertEquals(TaskStart.Result.STARTED,
                    fixture.chunky.startGenerationTask(new GenerationTask(fixture.chunky, selection)));
            assertTrue(fixture.world.chunkCheckRequested.await(1, TimeUnit.SECONDS));
            assertTrue(fixture.chunky.stopGenerationTask(fixture.world.getName(), false));

            chunkGenerated.complete(false);
            final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
            while (fixture.chunky.getGenerationTasks().containsKey(fixture.world.getName())
                    && System.nanoTime() < deadline) {
                Thread.sleep(10);
            }

            assertFalse(fixture.world.generationRequested.get());
            assertFalse(fixture.chunky.getGenerationTasks().containsKey(fixture.world.getName()));
            assertEquals("0", load(fixture.taskFile()).getProperty("chunks"));
        }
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
            this(CompletableFuture.completedFuture(false));
        }

        private Fixture(final CompletableFuture<Boolean> chunkGenerated) throws IOException {
            directory = Files.createTempDirectory("chunky-rate-limit-");
            world = new TestWorld(directory, chunkGenerated);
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
        private final CountDownLatch chunkCheckRequested = new CountDownLatch(1);
        private final CountDownLatch chunkRequested = new CountDownLatch(1);
        private final AtomicBoolean generationRequested = new AtomicBoolean();

        private TestWorld(final Path directory, final CompletableFuture<Boolean> chunkGenerated) {
            this.directory = directory;
            this.chunkGenerated = chunkGenerated;
        }

        @Override public String getName() { return "world"; }
        @Override public String getKey() { return "minecraft:overworld"; }
        @Override public CompletableFuture<Boolean> isChunkGenerated(final int x, final int z) {
            chunkCheckRequested.countDown();
            return chunkGenerated;
        }
        @Override public CompletableFuture<Void> getChunkAtAsync(final int x, final int z) {
            generationRequested.set(true);
            chunkRequested.countDown();
            return CompletableFuture.completedFuture(null);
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
