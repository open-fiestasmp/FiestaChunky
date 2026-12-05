package org.popcraft.chunky.command;

import org.popcraft.chunky.Chunky;
import org.popcraft.chunky.GenerationTask;
import org.popcraft.chunky.Selection;
import org.popcraft.chunky.platform.Sender;
import org.popcraft.chunky.platform.World;
import org.popcraft.chunky.shape.ShapeType;
import org.popcraft.chunky.util.Formatting;
import org.popcraft.chunky.util.Input;
import org.popcraft.chunky.util.TranslationKey;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

import static org.popcraft.chunky.util.Translator.translate;

public class StartCommand implements ChunkyCommand {
    private final Chunky chunky;

    public StartCommand(final Chunky chunky) {
        this.chunky = chunky;
    }

    @Override
    public void execute(final Sender sender, final CommandArguments arguments) {
        if (arguments.size() > 0) {
            final String worldName = arguments.next().orElse("");
            final Optional<World> world = Input.tryWorld(chunky, worldName);
            if (world.isPresent()) {
                chunky.getSelection().world(world.get());
            } else {
                sender.sendMessagePrefixed(TranslationKey.FORMAT_WORLD_NOT_FOUND, worldName, Formatting.worlds(chunky.getServer().getWorlds()));
                return;
            }
        }
        if (arguments.size() > 1) {
            final String shapeName = arguments.next().orElse("");
            final Optional<String> shape = Input.tryShape(shapeName);
            if (shape.isPresent()) {
                chunky.getSelection().shape(shape.get());
            } else {
                sender.sendMessagePrefixed(TranslationKey.FORMAT_SHAPE_NOT_FOUND, shapeName, String.join(", ", ShapeType.all().stream().sorted().toList()));
                return;
            }
        }
        if (arguments.size() > 2) {
            final Optional<Double> centerX = arguments.next().flatMap(Input::tryDoubleSuffixed).filter(c -> !Input.isPastWorldLimit(c));
            final Optional<Double> centerZ = arguments.next().flatMap(Input::tryDoubleSuffixed).filter(c -> !Input.isPastWorldLimit(c));
            if (centerX.isPresent() && centerZ.isPresent()) {
                chunky.getSelection().center(centerX.get(), centerZ.get());
            } else {
                sender.sendMessage(TranslationKey.HELP_START);
                return;
            }
        }
        if (arguments.size() > 4) {
            final Optional<Double> radiusX = arguments.next().flatMap(Input::tryDoubleSuffixed).filter(r -> r >= 0 && !Input.isPastWorldLimit(r));
            if (radiusX.isPresent()) {
                chunky.getSelection().radius(radiusX.get());
            } else {
                sender.sendMessage(TranslationKey.HELP_START);
                return;
            }
        }
        if (arguments.size() > 5) {
            final Optional<Double> radiusZ = arguments.next().flatMap(Input::tryDoubleSuffixed).filter(r -> r >= 0 && !Input.isPastWorldLimit(r));
            if (radiusZ.isPresent()) {
                chunky.getSelection().radiusZ(radiusZ.get());
            } else {
                sender.sendMessage(TranslationKey.HELP_START);
                return;
            }
        }
        final Selection current = chunky.getSelection().build();
        if (chunky.getGenerationTasks().containsKey(current.world().getName())) {
            sender.sendMessagePrefixed(TranslationKey.FORMAT_STARTED_ALREADY, current.world().getName());
            return;
        }
        if (current.radiusX() > chunky.getLimit()) {
            sender.sendMessagePrefixed(TranslationKey.FORMAT_START_LIMIT, Formatting.number(chunky.getLimit()));
            return;
        }
        start(sender, current, false);
    }

    private void start(final Sender sender, final Selection selection, final boolean replaceSavedTask) {
        final GenerationTask generationTask = new GenerationTask(chunky, selection);
        if (sender.isPlayer()) {
            generationTask.setOwner(sender.getName());
        }
        switch (chunky.startGenerationTask(generationTask, replaceSavedTask)) {
            case STARTED -> sender.sendMessagePrefixed(TranslationKey.FORMAT_START, selection.world().getName(), translate("shape_" + selection.shape()), Formatting.number(selection.centerX()), Formatting.number(selection.centerZ()), Formatting.radius(selection));
            case ALREADY_RUNNING -> sender.sendMessagePrefixed(TranslationKey.FORMAT_STARTED_ALREADY, selection.world().getName());
            case BUSY -> sender.sendMessagePrefixed(TranslationKey.FORMAT_START_BUSY, selection.world().getName());
            case ADMISSION_HELD -> sender.sendMessagePrefixed(TranslationKey.FORMAT_TASK_ADMISSION_HELD);
            case SAVED_TASK_EXISTS -> {
                chunky.setPendingAction(sender, () -> start(sender, selection, true));
                sender.sendMessagePrefixed(TranslationKey.FORMAT_START_CONFIRM, "/chunky continue", "/chunky confirm");
            }
            case LOAD_FAILED -> sender.sendMessagePrefixed(TranslationKey.FORMAT_CONTINUE_FAILED, selection.world().getName());
            case REJECTED, SHUTTING_DOWN, NO_TASK, CANCELLED_TASK -> sender.sendMessagePrefixed(TranslationKey.FORMAT_START_REJECTED, selection.world().getName());
        }
    }

    @Override
    public List<String> suggestions(final CommandArguments arguments) {
        if (arguments.size() == 1) {
            final List<String> suggestions = new ArrayList<>();
            chunky.getServer().getWorlds().forEach(world -> suggestions.add(world.getName()));
            return suggestions;
        } else if (arguments.size() == 2) {
            return ShapeType.all();
        }
        return List.of();
    }
}
