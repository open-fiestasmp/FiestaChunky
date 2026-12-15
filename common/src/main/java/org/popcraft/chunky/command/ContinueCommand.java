package org.popcraft.chunky.command;

import org.popcraft.chunky.Chunky;
import org.popcraft.chunky.platform.Sender;
import org.popcraft.chunky.platform.World;
import org.popcraft.chunky.util.Formatting;
import org.popcraft.chunky.util.Input;
import org.popcraft.chunky.util.TranslationKey;
import org.popcraft.chunky.util.TaskStart;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

public class ContinueCommand implements ChunkyCommand {
    private final Chunky chunky;

    public ContinueCommand(final Chunky chunky) {
        this.chunky = chunky;
    }

    @Override
    public void execute(final Sender sender, final CommandArguments arguments) {
        final List<World> worlds;
        if (arguments.size() > 0) {
            final String worldName = arguments.joined();
            final Optional<World> world = Input.tryWorld(chunky, worldName);
            if (world.isEmpty()) {
                sender.sendMessagePrefixed(TranslationKey.FORMAT_WORLD_NOT_FOUND, worldName, Formatting.worlds(chunky.getServer().getWorlds()));
                return;
            }
            worlds = List.of(world.get());
        } else {
            worlds = chunky.getServer().getWorlds();
        }
        boolean foundTask = false;
        final String owner = sender.isPlayer() ? sender.getName() : null;
        for (final World world : worlds) {
            switch (chunky.continueGenerationTask(world, owner)) {
                case STARTED -> {
                    foundTask = true;
                    sender.sendMessagePrefixed(TranslationKey.FORMAT_CONTINUE, world.getName());
                }
                case ALREADY_RUNNING -> {
                    foundTask = true;
                    sender.sendMessagePrefixed(TranslationKey.FORMAT_STARTED_ALREADY, world.getName());
                }
                case BUSY -> {
                    foundTask = true;
                    sender.sendMessagePrefixed(TranslationKey.FORMAT_START_BUSY, world.getName());
                }
                case ADMISSION_HELD -> {
                    foundTask = true;
                    sender.sendMessagePrefixed(TranslationKey.FORMAT_TASK_ADMISSION_HELD);
                }
                case LOAD_FAILED -> {
                    foundTask = true;
                    sender.sendMessagePrefixed(TranslationKey.FORMAT_CONTINUE_FAILED, world.getName());
                }
                case REJECTED, SHUTTING_DOWN -> {
                    foundTask = true;
                    sender.sendMessagePrefixed(TranslationKey.FORMAT_START_REJECTED, world.getName());
                }
                case NO_TASK, CANCELLED_TASK -> { }
            }
        }
        if (!foundTask) {
            sender.sendMessagePrefixed(TranslationKey.FORMAT_CONTINUE_NO_TASKS);
        }
    }

    @Override
    public List<String> suggestions(final CommandArguments arguments) {
        if (arguments.size() == 1) {
            final List<String> suggestions = new ArrayList<>();
            chunky.getServer().getWorlds().forEach(world -> suggestions.add(world.getName()));
            return suggestions;
        }
        return List.of();
    }
}
