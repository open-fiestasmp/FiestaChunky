package org.popcraft.chunky.platform;

import java.nio.file.Path;
import java.util.Optional;

public interface Config {
    Path getDirectory();

    default Optional<Path> getTaskAdmissionHoldFile() {
        return Optional.empty();
    }
    int getVersion();

    String getLanguage();

    boolean getContinueOnRestart();

    boolean isForceLoadExistingChunks();

    boolean isSilent();

    void setSilent(boolean silent);

    int getUpdateInterval();

    void setUpdateInterval(int updateInterval);

    void reload();
}
