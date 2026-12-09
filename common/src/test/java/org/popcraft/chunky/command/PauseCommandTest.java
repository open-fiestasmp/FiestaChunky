package org.popcraft.chunky.command;

import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.popcraft.chunky.Chunky;
import org.popcraft.chunky.platform.Config;
import org.popcraft.chunky.platform.Sender;
import org.popcraft.chunky.platform.Server;
import org.popcraft.chunky.platform.World;
import org.popcraft.chunky.platform.impl.GsonConfig;
import org.popcraft.chunky.platform.util.Location;
import org.popcraft.chunky.util.TranslationKey;

import java.io.IOException;
import java.lang.reflect.Proxy;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

public class PauseCommandTest {
    @Rule
    public final TemporaryFolder temporaryFolder = new TemporaryFolder();

    @Test
    public void idleConsolePauseDoesNotEmitAResponse() throws IOException {
        final Chunky chunky = createChunky();
        final TestSender console = new TestSender(false);
        try {
            chunky.getCommands().get(CommandLiteral.PAUSE).execute(console, CommandArguments.empty());
            assertTrue(console.messages.isEmpty());
        } finally {
            chunky.disable();
        }
    }

    @Test
    public void idlePlayerPauseStillExplainsThereIsNoTask() throws IOException {
        final Chunky chunky = createChunky();
        final TestSender player = new TestSender(true);
        try {
            chunky.getCommands().get(CommandLiteral.PAUSE).execute(player, CommandArguments.empty());
            assertEquals(List.of(TranslationKey.FORMAT_PAUSE_NO_TASKS), player.messages);
        } finally {
            chunky.disable();
        }
    }

    private Chunky createChunky() throws IOException {
        final Path directory = temporaryFolder.newFolder().toPath();
        final Config config = new GsonConfig(directory.resolve("config.json"), directory.resolve("data"));
        final World world = proxy(World.class, (proxy, method, args) ->
            method.getName().equals("getName") ? "world" : null
        );
        final Server server = proxy(Server.class, (proxy, method, args) -> switch (method.getName()) {
            case "getWorlds" -> List.of(world);
            case "getIntegrations" -> Map.of();
            default -> null;
        });
        return new Chunky(server, config);
    }

    private static <T> T proxy(final Class<T> type, final java.lang.reflect.InvocationHandler handler) {
        return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[] {type}, handler));
    }

    private static final class TestSender implements Sender {
        private final boolean player;
        private final List<String> messages = new ArrayList<>();

        private TestSender(final boolean player) {
            this.player = player;
        }

        @Override
        public boolean isPlayer() {
            return player;
        }

        @Override
        public String getName() {
            return player ? "test-player" : "CONSOLE";
        }

        @Override
        public World getWorld() {
            return null;
        }

        @Override
        public Location getLocation() {
            return null;
        }

        @Override
        public boolean hasPermission(final String permission) {
            return true;
        }

        @Override
        public void sendMessage(final String key, final boolean prefixed, final Object... args) {
            messages.add(key);
        }
    }
}
