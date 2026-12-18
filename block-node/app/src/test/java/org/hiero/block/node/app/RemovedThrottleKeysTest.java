// SPDX-License-Identifier: Apache-2.0
package org.hiero.block.node.app;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.swirlds.config.api.Configuration;
import com.swirlds.config.api.ConfigurationBuilder;
import com.swirlds.config.extensions.sources.SimpleConfigSource;
import java.util.List;
import java.util.Map;
import java.util.logging.Level;
import java.util.logging.Logger;
import org.hiero.block.node.app.fixtures.logging.TestLogHandler;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/// Verifies the startup warning for per-client throttle settings that no longer exist.
class RemovedThrottleKeysTest {

    @Test
    @DisplayName("Removed per-client properties are found, kept node-wide properties are not")
    void findsRemovedPropertiesOnly() {
        final Configuration configuration = ConfigurationBuilder.create()
                .withSource(new SimpleConfigSource("throttle.serverStatus.ratePerSecond", "5"))
                .withSource(new SimpleConfigSource("throttle.global.clientStateTtlMinutes", "30"))
                .withSource(new SimpleConfigSource("throttle.global.serverStatusMaxConcurrent", "10"))
                .build();

        assertEquals(
                List.of("throttle.global.clientStateTtlMinutes", "throttle.serverStatus.ratePerSecond"),
                RemovedThrottleKeys.find(configuration, Map.of()));
    }

    @Test
    @DisplayName("Removed per-client environment variables are found, kept node-wide ones are not")
    void findsRemovedEnvironmentVariablesOnly() {
        final Map<String, String> environment = Map.of(
                "THROTTLE_GETTSSDATA_MAX_CONCURRENT_PER_CLIENT", "2",
                "THROTTLE_GLOBAL_CLIENT_STATE_SWEEP_INTERVAL_MINUTES", "5",
                "THROTTLE_GLOBAL_GET_TSS_DATA_MAX_CONCURRENT", "100");

        assertEquals(
                List.of(
                        "THROTTLE_GETTSSDATA_MAX_CONCURRENT_PER_CLIENT",
                        "THROTTLE_GLOBAL_CLIENT_STATE_SWEEP_INTERVAL_MINUTES"),
                RemovedThrottleKeys.find(ConfigurationBuilder.create().build(), environment));
    }

    @Test
    @DisplayName("One WARNING is logged when a removed setting is set")
    void logsOneWarningWhenRemovedSettingIsSet() {
        final TestLogHandler logHandler = warn(
                Map.of("THROTTLE_SERVERSTATUS_RATE_PER_SECOND", "5", "THROTTLE_GETADDRESSBOOK_BURST_TOLERANCE", "1"));

        assertEquals(1, logHandler.countContaining(Level.WARNING, "Ignoring removed per-client throttle settings"));
    }

    @Test
    @DisplayName("Nothing is logged when no removed setting is set")
    void logsNothingWhenNoRemovedSettingIsSet() {
        final TestLogHandler logHandler = warn(Map.of("THROTTLE_GLOBAL_SERVER_STATUS_MAX_CONCURRENT", "10"));

        assertEquals(0, logHandler.countContaining("Ignoring removed per-client throttle settings"));
    }

    private static TestLogHandler warn(final Map<String, String> environment) {
        final TestLogHandler logHandler = new TestLogHandler();
        final Logger logger = Logger.getLogger(RemovedThrottleKeys.class.getName());
        logger.addHandler(logHandler);
        try {
            RemovedThrottleKeys.warnIfSet(ConfigurationBuilder.create().build(), environment);
        } finally {
            logger.removeHandler(logHandler);
        }
        return logHandler;
    }
}
