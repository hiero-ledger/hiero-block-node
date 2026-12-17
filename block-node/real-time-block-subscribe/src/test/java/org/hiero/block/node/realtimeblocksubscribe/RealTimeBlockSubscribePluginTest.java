// SPDX-License-Identifier: Apache-2.0
package org.hiero.block.node.realtimeblocksubscribe;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ScheduledExecutorService;
import org.hiero.block.node.app.fixtures.async.BlockingExecutor;
import org.hiero.block.node.app.fixtures.async.ScheduledBlockingExecutor;
import org.hiero.block.node.app.fixtures.plugintest.NoBlocksHistoricalBlockFacility;
import org.hiero.block.node.app.fixtures.plugintest.PluginTestBase;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/// Tests the `blockNodeSourcesPath` handling in [RealTimeBlockSubscribePlugin#init].
@DisplayName("RealTimeBlockSubscribePlugin")
class RealTimeBlockSubscribePluginTest
        extends PluginTestBase<RealTimeBlockSubscribePlugin, BlockingExecutor, ScheduledExecutorService> {

    private static final String SOURCES_KEY = "realTimeBlockSubscribe.blockNodeSourcesPath";

    RealTimeBlockSubscribePluginTest() {
        super(
                new BlockingExecutor(new LinkedBlockingQueue<>()),
                new ScheduledBlockingExecutor(new LinkedBlockingQueue<>()));
    }

    @Test
    @DisplayName("empty sources path disables the plugin without failing")
    void emptyPathDisabled() {
        assertDoesNotThrow(() -> start(
                new RealTimeBlockSubscribePlugin(), new NoBlocksHistoricalBlockFacility(), Map.of(SOURCES_KEY, "")));
    }

    @Test
    @DisplayName("missing sources path fails fast at init")
    void missingPathFails(@TempDir final Path dir) {
        final String missing = dir.resolve("missing.json").toString();
        assertThrows(
                IllegalStateException.class,
                () -> start(
                        new RealTimeBlockSubscribePlugin(),
                        new NoBlocksHistoricalBlockFacility(),
                        Map.of(SOURCES_KEY, missing)));
    }

    @Test
    @DisplayName("present sources path starts")
    void presentPathStarts(@TempDir final Path dir) throws IOException {
        final Path file = Files.writeString(dir.resolve("peers.json"), "{}");
        assertDoesNotThrow(() -> start(
                new RealTimeBlockSubscribePlugin(),
                new NoBlocksHistoricalBlockFacility(),
                Map.of(SOURCES_KEY, file.toString())));
    }
}
