# Writing a Block Node Plugin

## Overview

This guide shows how to write your own Block Node plugin outside this repository, build it, test it locally, deploy it to a Block Node with the Helm chart, and confirm that it runs. The example plugin logs every Nth block that the Block Node stores, with N read from the Block Node configuration.

For how plugins fit into the Block Node, their lifecycle, and the interfaces they can implement, see [Plugin System](./architecture/plugins.md). To add an official plugin inside this repository, see [Adding a New Plugin](./architecture/plugins.md#adding-a-new-plugin).

## Prerequisites

Before you begin, ensure you have:

- JDK 25 or later. The Block Node runs on Java 25, so the example compiles for Java 25.
- Gradle, in a version that supports your JDK (see Gradle's [compatibility matrix](https://docs.gradle.org/current/userguide/compatibility.html)).
- Docker, to test the plugin locally ([Step 6](#step-6-test-the-plugin-locally)).
- A place to host the plugin JAR: a Maven repository served over HTTPS and readable without credentials, or a web server ([Step 7](#step-7-publish-and-deploy-the-plugin)).
- A Block Node deployed with the Helm chart, using the default `plugins.source: maven`, and the values file you deploy it with. See [Bare Metal Single Node Kubernetes Deployment](./operations/single-node-k8s-deployment.md).

## Step 1: Set up the project

The plugin API is published to Maven Central as `org.hiero.block-node:spi-plugins`. Use the same version as the Block Node you deploy to (the `APP VERSION` that `helm list -n <namespace>` shows).

Create `settings.gradle.kts`:

```kotlin
rootProject.name = "block-logger-plugin"
```

Create `build.gradle.kts`:

```kotlin
plugins {
    `java-library`
    `maven-publish`
}

group = "com.example"
version = "1.0.0"

val blockNodeVersion = "0.47.0"

repositories { mavenCentral() }

dependencies {
    // Provided by the Block Node at runtime, so compile against them only.
    compileOnly("org.hiero.block-node:spi-plugins:$blockNodeVersion")
}

tasks.withType<JavaCompile>().configureEach { options.release = 25 }

publishing {
    publications { create<MavenPublication>("plugin") { from(components["java"]) } }
    repositories { maven { url = uri("https://maven.example.com/releases") } }
}
```

Replace the URL with your Maven repository, and add credentials if it needs them for uploads (see Gradle's [Maven Publish Plugin](https://docs.gradle.org/current/userguide/publishing_maven.html) documentation).

The Block Node already contains the plugin API and its dependencies, so the example declares them as `compileOnly`. The plugin's published POM then lists no dependencies, and the Block Node downloads only the plugin JAR.

## Step 2: Add the configuration

A plugin reads its settings from a configuration record. The Block Node loads the record only if the module registers it through a `ConfigurationExtension`.

Create `src/main/java/com/example/blocklogger/BlockLoggerConfig.java`:

```java
package com.example.blocklogger;

import com.swirlds.config.api.ConfigData;
import com.swirlds.config.api.ConfigProperty;
import com.swirlds.config.api.validation.annotation.Min;

/** Configuration for the block logger plugin. */
@ConfigData("block.logger")
public record BlockLoggerConfig(@ConfigProperty(defaultValue = "1") @Min(1) int logInterval) {}
```

Create `src/main/java/com/example/blocklogger/BlockLoggerConfigExtension.java`:

```java
package com.example.blocklogger;

import com.swirlds.config.api.ConfigurationExtension;
import java.util.Set;

/** Registers the plugin's configuration record with the Block Node. */
public class BlockLoggerConfigExtension implements ConfigurationExtension {
    @Override
    public Set<Class<? extends Record>> getConfigDataTypes() {
        return Set.of(BlockLoggerConfig.class);
    }
}
```

`@Min(1)` makes the Block Node refuse a value below `1` at startup.

The Block Node reads each setting from an environment variable. The name is the `@ConfigData` prefix in uppercase with `.` replaced by `_`, then `_`, then the property name with `_` before each uppercase letter. For example, `block.logger` and `logInterval` become `BLOCK_LOGGER_LOG_INTERVAL`.

Use a lowercase, dot-separated prefix, like the official plugins. The prefix is not split at uppercase letters, so a prefix of `blockLogger` becomes `BLOCKLOGGER_LOG_INTERVAL`.

## Step 3: Implement the plugin

A plugin implements `BlockNodePlugin`. All its methods have default implementations, so implement only the ones you need:

- `init(BlockNodeContext, ServiceBuilder)` - called at startup. Use the context to read configuration, register for notifications, and create metrics.
- `start()` - called after every plugin is initialized. Start any background threads here.
- `stop()` - called at shutdown.
- `name()` - the plugin's name, by default its class name.

To react to blocks, also implement `BlockNotificationHandler` and register it with the Block Node's messaging facility in `init`.

Create `src/main/java/com/example/blocklogger/BlockLoggerPlugin.java`:

```java
package com.example.blocklogger;

import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import org.hiero.block.node.spi.BlockNodeContext;
import org.hiero.block.node.spi.BlockNodePlugin;
import org.hiero.block.node.spi.ServiceBuilder;
import org.hiero.block.node.spi.blockmessaging.BlockNotificationHandler;
import org.hiero.block.node.spi.blockmessaging.PersistedNotification;

/** Logs every Nth block that the Block Node stores. */
public class BlockLoggerPlugin implements BlockNodePlugin, BlockNotificationHandler {
    private static final Logger LOGGER = System.getLogger(BlockLoggerPlugin.class.getName());

    private int logInterval;

    @Override
    public void init(final BlockNodeContext context, final ServiceBuilder serviceBuilder) {
        logInterval = context.configuration().getConfigData(BlockLoggerConfig.class).logInterval();
        context.blockMessaging().registerBlockNotificationHandler(this, false, name());
        LOGGER.log(Level.INFO, "Block logger initialized, logging every {0} blocks", logInterval);
    }

    @Override
    public void handlePersisted(final PersistedNotification notification) {
        if (notification.succeeded() && notification.blockNumber() % logInterval == 0) {
            LOGGER.log(Level.INFO, "Stored block {0}", notification.blockNumber());
        }
    }
}
```

`registerBlockNotificationHandler` takes the handler, a hint that the handler is CPU-intensive (`true`) or IO-intensive (`false`), and a name for the handler's thread and logs. Each handler runs on its own thread, and a slow handler applies back pressure to the Block Node's notifications, so keep handlers fast and move slow work to your own thread.

`BlockNotificationHandler` has one method per notification; override only the ones you need. For example, `handleVerification` receives the result of verifying a block, and `handlePersisted` the result of storing it. Both can be failures, so check `success()` or `succeeded()`, as the example does. Each plugin that stores blocks sends its own `PersistedNotification`, for example `blocks-file-recent` and `blocks-file-historic` in the default plugin set, so the example can log the same block more than once. If your plugin must act on each block only once, keep track of the block numbers it has handled.

For everything else a plugin can use, such as metrics, the stored blocks, and its own gRPC or HTTP service, see the plugin API in [`block-node/spi-plugins`](https://github.com/hiero-ledger/hiero-block-node/tree/main/block-node/spi-plugins/src/main/java/org/hiero/block/node/spi). The official plugins in [`block-node/`](https://github.com/hiero-ledger/hiero-block-node/tree/main/block-node) are working examples; [`health`](https://github.com/hiero-ledger/hiero-block-node/tree/main/block-node/health/src/main/java/org/hiero/block/node/health) has a plugin, a configuration record, and a configuration extension, like this example.

## Step 4: Declare the module

The Block Node discovers plugins as Java module services. Create `src/main/java/module-info.java`:

```java
module com.example.blocklogger {
    requires org.hiero.block.node.spi;
    requires com.swirlds.config.api;

    exports com.example.blocklogger;

    provides org.hiero.block.node.spi.BlockNodePlugin with com.example.blocklogger.BlockLoggerPlugin;
    provides com.swirlds.config.api.ConfigurationExtension with com.example.blocklogger.BlockLoggerConfigExtension;
}
```

- `provides ... BlockNodePlugin` registers the plugin. The Block Node loads every plugin it finds this way.
- `provides ... ConfigurationExtension` registers the configuration record from [Step 2](#step-2-add-the-configuration).
- Use your own package names. When the Helm chart downloads plugins, it skips any JAR that contains a package the Block Node already has, so a plugin that reuses a Block Node package is never loaded.

## Step 5: Build the plugin

```bash
gradle build
```

Check that the JAR is a module that provides the plugin:

```bash
jar --describe-module --file=build/libs/block-logger-plugin-1.0.0.jar
```

The output includes:

```text
provides org.hiero.block.node.spi.BlockNodePlugin with com.example.blocklogger.BlockLoggerPlugin
```

## Step 6: Test the plugin locally

Before you publish the plugin, check that it loads and reads its configuration in a local Block Node. The `hiero-block-node-full` image contains the official plugins and starts the ones listed in `BN_PLUGINS`. Mount your JAR into its plugins folder:

```bash
docker run -d --name block-node-plugin-test \
  -e BN_PLUGINS=facility-app-state,facility-messaging,health \
  -e BLOCK_LOGGER_LOG_INTERVAL=100 \
  -v "$PWD/build/libs/block-logger-plugin-1.0.0.jar:/opt/hiero/block-node/app-0.47.0/plugins/block-logger-plugin-1.0.0.jar:ro" \
  ghcr.io/hiero-ledger/hiero-block-node-full:0.47.0
```

Use your `blockNodeVersion` in the image tag and in the `app-<version>` folder. The Block Node does not start without `facility-app-state` and `facility-messaging`.

Check the log:

```bash
docker logs block-node-plugin-test 2>&1 | grep -E 'BlockLoggerPlugin|block.logger'
```

The output includes:

```text
ConfigLogger#log          block.logger.logInterval = *****
BlockNodeApp#<init>       BlockLoggerPlugin
BlockLoggerPlugin#init    Block logger initialized, logging every 100 blocks
```

No blocks arrive in this container, so the plugin only initializes. To see it handle blocks, deploy it to a Block Node that receives blocks ([Step 7](#step-7-publish-and-deploy-the-plugin)). To stop and remove the container, run `docker rm -f block-node-plugin-test`.

The Block Node's own plugin test fixtures are not published to Maven Central. Test your plugin's logic with your own unit tests, and test the plugin inside a Block Node with this local run and [Step 8](#step-8-confirm-the-plugin-runs).

## Step 7: Publish and deploy the plugin

A plugin runs inside the Block Node process, with access to everything the plugin API provides, including the blocks, the configuration, and the network services. Install only plugins that you trust.

1. Publish the plugin to your Maven repository:

   ```bash
   gradle publish
   ```

   If you cannot host a Maven repository that is served over HTTPS and readable without credentials, upload the JAR to a web server instead, and download it with an init container as described in [Non-Maven plugins (manual JAR placement)](./configuration.md#non-maven-plugins-manual-jar-placement).

2. Add the plugin to the values file that you deploy the Block Node with:

   ```yaml
   plugins:
     thirdParty:
       - "com.example:block-logger-plugin:1.0.0"
     repositories:
       # Start from the list that your Block Node already uses, then add your repository.
       - id: central
         url: https://repo1.maven.org/maven2
       - id: example
         url: https://maven.example.com/releases
   blockNode:
     config:
       BLOCK_LOGGER_LOG_INTERVAL: "100"
   ```

   - Keep these entries in the values file you always deploy with, not in a separate file. A later upgrade or Solo Provisioner `reconfigure` without them resets `plugins.thirdParty` and removes the plugin.
   - `plugins.repositories` replaces the list your Block Node uses, so copy that list first. Run `helm get values <release> -n <namespace> --all` to see it.
   - Your repository must be served over HTTPS and readable without credentials. See [Third-party plugins (Maven-resolvable)](./configuration.md#third-party-plugins-maven-resolvable).
3. Apply your values files, with the chart version you already run (the `CHART` column of `helm list -n <namespace>`, for example `block-node-server-0.47.0`). Pass every values file you deploy with:

   ```bash
   helm upgrade <release> oci://ghcr.io/hiero-ledger/hiero-block-node/block-node-server \
     --version <chart-version> -n <namespace> -f <your-values-file>.yaml
   ```

   If you deployed the Block Node with Solo Provisioner, run `sudo solo-provisioner block node reconfigure --profile=<profile> --values=<your-values-file>.yaml` instead.

The pod restarts and loads the plugin. A plugin cannot be loaded into a running Block Node without a restart.

## Step 8: Confirm the plugin runs

1. Find the Block Node pod, for example `<release>-block-node-server-0`:

   ```bash
   kubectl get pods -n <namespace>
   ```
2. Check that the JAR is in the plugins folder:

   ```bash
   kubectl exec -n <namespace> <block-node-pod> -- ls /opt/hiero/block-node/app-<version>/plugins
   ```

   The list includes `block-logger-plugin-1.0.0.jar`. If it does not, check the chart's resolver log with `kubectl logs -n <namespace> <block-node-pod> -c resolve-plugins`, or, if you download the JAR with an init container, that container's log.

3. Check the Block Node log:

   ```bash
   kubectl logs -n <namespace> <block-node-pod> | grep -E 'BlockLoggerPlugin|block.logger'
   ```

   At startup, the Block Node lists the plugin class and the plugin's settings, then the plugin logs its own messages:

   ```text
   [org.hiero.block.node.app.logging.ConfigLogger log]     block.logger.logInterval = *****
   [org.hiero.block.node.app.BlockNodeApp <init>]     BlockLoggerPlugin
   [com.example.blocklogger.BlockLoggerPlugin init] Block logger initialized, logging every 100 blocks
   [com.example.blocklogger.BlockLoggerPlugin handlePersisted] Stored block 1,500
   ```

The Block Node masks a setting's value in its log unless the record field is annotated with `@Loggable`. That annotation is in the Block Node's `base` module, which the example does not use, so `block.logger.logInterval` shows `*****`.

## Update or remove the plugin

Before you upgrade the Block Node, set `blockNodeVersion` in `build.gradle.kts` to the new version, then rebuild and test the plugin, and release it as a new version.

To roll out a new version or remove the plugin, change the values file you deploy with and apply it. See [Third-party plugins (Maven-resolvable)](./configuration.md#third-party-plugins-maven-resolvable), or [Non-Maven plugins (manual JAR placement)](./configuration.md#non-maven-plugins-manual-jar-placement) if you download the JAR with an init container.

## Troubleshooting

|                                                                    Symptom                                                                    |                                                                             Likely cause                                                                             |                                                                                                Resolution                                                                                                 |
|-----------------------------------------------------------------------------------------------------------------------------------------------|----------------------------------------------------------------------------------------------------------------------------------------------------------------------|-----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| The local Block Node in [Step 6](#step-6-test-the-plugin-locally) does not list the plugin class                                              | The JAR path in `-v` does not exist, so Docker mounts an empty folder in its place.                                                                                  | Run `docker rm -f block-node-plugin-test`, delete the empty folder Docker created at the JAR path, run `gradle build`, and start the container again.                                                     |
| The Block Node log does not list the plugin class                                                                                             | The JAR is not in the plugins folder, or `module-info.java` does not provide `BlockNodePlugin`.                                                                      | Check the plugins folder ([Step 8](#step-8-confirm-the-plugin-runs)) and the `jar --describe-module` output ([Step 5](#step-5-build-the-plugin)). Use package names that the Block Node does not contain. |
| A setting stays at its default value                                                                                                          | The environment variable name does not match the setting.                                                                                                            | See the naming rule in [Step 2](#step-2-add-the-configuration).                                                                                                                                           |
| The Block Node exits at startup with `ConfigViolationException: Configuration failed based on 1 violations!`                                  | A setting has a value that its configuration record does not allow, for example `BLOCK_LOGGER_LOG_INTERVAL=0` with `@Min(1)`. The message does not name the setting. | Check the values in `blockNode.config` against the annotations in your configuration records ([Step 2](#step-2-add-the-configuration)).                                                                   |
| The pod stays in `Init:Error` or `Init:CrashLoopBackOff`, and the `resolve-plugins` log shows `The following artifacts could not be resolved` | The coordinates are wrong, the version is not published, or the repository is missing from `plugins.repositories` or needs credentials.                              | Check the coordinates in `plugins.thirdParty` and the repository list. See [Third-party plugins (Maven-resolvable)](./configuration.md#third-party-plugins-maven-resolvable).                             |
| The `resolve-plugins` log shows `Blocked mirror for repositories`                                                                             | The repository uses plain HTTP.                                                                                                                                      | See [Third-party plugins (Maven-resolvable)](./configuration.md#third-party-plugins-maven-resolvable).                                                                                                    |
| `resolve-plugins` fails with a certificate error                                                                                              | The repository's certificate is issued by a private certificate authority.                                                                                           | See [Third-party plugins (Maven-resolvable)](./configuration.md#third-party-plugins-maven-resolvable).                                                                                                    |
| The plugin is gone after a later upgrade or Solo Provisioner `reconfigure`                                                                    | The plugin entries were not in the values file used for that change.                                                                                                 | Add them to the values file you always deploy with ([Step 7](#step-7-publish-and-deploy-the-plugin)).                                                                                                     |
| An updated plugin does not take effect                                                                                                        | The new build was published under the same version.                                                                                                                  | Publish a new version and update `plugins.thirdParty`.                                                                                                                                                    |
| An init container's log shows `<file>: FAILED`, and the pod stays in `Init:Error` or `Init:CrashLoopBackOff`                                  | The downloaded JAR does not match the checksum.                                                                                                                      | See [Non-Maven plugins (manual JAR placement)](./configuration.md#non-maven-plugins-manual-jar-placement).                                                                                                |
| The plugin still loads after you removed its download init container                                                                          | The JAR is still in the plugins folder.                                                                                                                              | See [Non-Maven plugins (manual JAR placement)](./configuration.md#non-maven-plugins-manual-jar-placement).                                                                                                |
