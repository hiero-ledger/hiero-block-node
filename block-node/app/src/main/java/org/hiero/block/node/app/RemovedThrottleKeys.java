// SPDX-License-Identifier: Apache-2.0
package org.hiero.block.node.app;

import static java.lang.System.Logger.Level.WARNING;

import com.swirlds.config.api.Configuration;
import edu.umd.cs.findbugs.annotations.NonNull;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;

/// Warns at startup about per-client throttle settings that no longer exist. Unknown keys are
/// silently ignored by the configuration, so without this an operator's per-client settings would
/// quietly stop applying.
///
/// Both property names and environment variables are checked: environment variables are only
/// mapped for config records that still exist, so a removed key set through the environment never
/// reaches [Configuration] at all.
final class RemovedThrottleKeys {
    private static final System.Logger LOGGER = System.getLogger(RemovedThrottleKeys.class.getName());

    /// Property name prefixes, or full names, of the removed per-client settings.
    private static final List<String> REMOVED_PROPERTIES = List.of(
            "throttle.serverStatus.",
            "throttle.serverStatusDetail.",
            "throttle.getAddressBook.",
            "throttle.getTssData.",
            "throttle.global.clientStateTtlMinutes",
            "throttle.global.clientStateSweepIntervalMinutes");

    /// The same settings as environment variables, as `AutomaticEnvironmentVariableConfigSource`
    /// names them.
    private static final List<String> REMOVED_ENVIRONMENT_VARIABLES = List.of(
            "THROTTLE_SERVERSTATUS_",
            "THROTTLE_SERVERSTATUSDETAIL_",
            "THROTTLE_GETADDRESSBOOK_",
            "THROTTLE_GETTSSDATA_",
            "THROTTLE_GLOBAL_CLIENT_STATE_TTL_MINUTES",
            "THROTTLE_GLOBAL_CLIENT_STATE_SWEEP_INTERVAL_MINUTES");

    private RemovedThrottleKeys() {}

    /// Logs one WARNING listing every removed throttle setting that is still set, if any.
    ///
    /// @param configuration the node configuration, for keys set in properties files or system
    ///     properties
    /// @param environment the process environment, for keys set as environment variables
    static void warnIfSet(@NonNull final Configuration configuration, @NonNull final Map<String, String> environment) {
        final List<String> found = find(configuration, environment);
        if (!found.isEmpty()) {
            LOGGER.log(
                    WARNING,
                    "Ignoring removed per-client throttle settings {0}. Per-client throttling was removed; only the "
                            + "node-wide ceilings under throttle.global apply. See docs/block-node/configuration.md.",
                    found);
        }
    }

    /// @return every removed throttle setting set in `configuration` or `environment`, sorted
    @NonNull
    static List<String> find(
            @NonNull final Configuration configuration, @NonNull final Map<String, String> environment) {
        final TreeSet<String> found = new TreeSet<>();
        configuration
                .getPropertyNames()
                .filter(name -> matchesAny(name, REMOVED_PROPERTIES))
                .forEach(found::add);
        for (final String name : environment.keySet()) {
            if (matchesAny(name, REMOVED_ENVIRONMENT_VARIABLES)) {
                found.add(name);
            }
        }
        return List.copyOf(found);
    }

    private static boolean matchesAny(@NonNull final String name, @NonNull final List<String> prefixes) {
        for (final String prefix : prefixes) {
            if (name.startsWith(prefix)) {
                return true;
            }
        }
        return false;
    }
}
