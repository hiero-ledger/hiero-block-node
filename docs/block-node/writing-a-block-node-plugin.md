# Writing a Block Node Plugin

## Overview

This guide shows how to write your own Block Node plugin outside the `hiero-block-node` repository, build it, test it on a local network with Solo, and deploy it to a Block Node. The example plugin logs each block that passes verification, with the number of transactions in it.

At startup, the Block Node loads the JARs in its plugins folder as Java modules and finds every module that provides `BlockNodePlugin`. It calls the `init` method of each plugin, then its `start` method, and calls `stop` at shutdown. To receive blocks, a plugin registers handlers with the Block Node's messaging facility.

For more on how plugins fit into the Block Node, see [Plugin System](./architecture/plugins.md). To add an official plugin to the `hiero-block-node` repository, see [Adding a New Plugin](./architecture/plugins.md#adding-a-new-plugin).

## Prerequisites

Before you begin, ensure you have:

- JDK 25 or later. The Block Node runs on Java 25.
- A Java build tool. The steps do not depend on a particular tool. [Appendix: Example Gradle setup](#appendix-example-gradle-setup) shows one way to set up the project.
- An OCI-compliant container toolset, such as Docker or Podman, with [kind](https://kind.sigs.k8s.io/) and `kubectl`. [Step 6](#step-6-test-the-plugin-on-a-local-network) runs the Solo network on a kind cluster. Install `kind` and `kubectl` yourself: Solo does not put its own copies on your `PATH`.
- The [Solo](https://solo.hiero.org/docs/simple-solo-setup/quickstart/) CLI, on a machine that meets the Solo [System Readiness](https://solo.hiero.org/docs/simple-solo-setup/system-readiness/) requirements.

## Step 1: Set up the project

Create a Java project with this layout. The steps below create the two Java files.

```text
block-logger-plugin/
├── settings.gradle.kts         # Or the build files of your build tool
├── build.gradle.kts
└── src/main/java/
    ├── module-info.java
    └── com/example/blocklogger/
        └── BlockLoggerPlugin.java
```

Add the plugin API from Maven Central, `org.hiero.block-node:spi-plugins`, to the project. Use the same version as the Block Node you deploy to. The versions are on the [Block Node releases](https://github.com/hiero-ledger/hiero-block-node/releases) page. Use the version without the leading `v` of the release tag.

The Block Node provides the plugin API and its dependencies at runtime. Declare them as compile-only dependencies, for example with Gradle `compileOnly` or the Maven `provided` scope, so that they are not packaged in the plugin JAR. If you compile with `javac` directly instead of a build tool, put the plugin API and all its compile dependencies on the module path. The `spi-plugins` POM lists them.

## Step 2: Choose where the plugin gets blocks

A plugin can get block data from several places. Most plugins need verified blocks.

|            Source            |                                                                                         What it carries                                                                                         |                                              How to use it                                              |
|------------------------------|-------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|---------------------------------------------------------------------------------------------------------|
| Verified Block Ring Buffer   | Whole blocks that passed verification. This is the output of the verification plugin.                                                                                                           | Implement `VerifiedBlockHandler` and call `registerVerifiedBlockHandler`.                               |
| Unverified Block Ring Buffer | Whole blocks that are not verified yet and do not come from the live publisher, for example blocks fetched by backfill or downloaded from cloud storage. The API calls them unvalidated blocks. | Implement `BlockNotificationHandler.handleUnvalidatedBlock` and call `registerUnvalidatedBlockHandler`. |
| Publish Ring Buffer          | Block items as they arrive from a publisher, before verification. Present only on a [Tier 1 Block Node](./glossary.md#tier-1-block-node).                                                       | Implement `BlockItemHandler` and call `registerBlockItemHandler`.                                       |
| Local or remote storage      | Blocks the Block Node has stored. Needs a local or remote persistence plugin. Useful for reading blocks out of order.                                                                           | Read blocks through `context.historicalBlockProvider()`.                                                |

The register methods are on the Block Node's messaging facility, `context.blockMessaging()`.

A slow handler holds back the component that sends to its ring buffer. On the Publish Ring Buffer, that is the publisher. To read block items without holding back the publisher, implement `NoBackPressureBlockItemHandler` and call `registerNoBackpressureBlockItemHandler`. If that handler falls too far behind, the Block Node calls its `onTooFarBehindError` method and stops sending it block items.

The example in this guide uses the Verified Block Ring Buffer.

## Step 3: Implement the plugin

A plugin implements `BlockNodePlugin`. Every method of `BlockNodePlugin` has a default implementation, but override all of them: `name`, `version`, `init`, `start`, and `stop`. The defaults are not suitable for a production deployment.

Create `src/main/java/com/example/blocklogger/BlockLoggerPlugin.java`:

```java
package com.example.blocklogger;

import com.hedera.hapi.node.base.SemanticVersion;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import org.hiero.block.api.BlockNodeVersions.PluginVersion;
import org.hiero.block.internal.BlockItemUnparsed;
import org.hiero.block.node.spi.BlockNodeContext;
import org.hiero.block.node.spi.BlockNodePlugin;
import org.hiero.block.node.spi.ServiceBuilder;
import org.hiero.block.node.spi.blockmessaging.VerifiedBlockEvent;
import org.hiero.block.node.spi.blockmessaging.VerifiedBlockHandler;

/** Logs each block that passes verification, with the number of transactions in it. */
public class BlockLoggerPlugin implements BlockNodePlugin, VerifiedBlockHandler {
    private static final Logger LOGGER = System.getLogger(BlockLoggerPlugin.class.getName());

    @Override
    public String name() {
        return "block-logger";
    }

    @Override
    public PluginVersion version() {
        return PluginVersion.newBuilder()
                .pluginId(BlockLoggerPlugin.class.getName())
                .pluginSoftwareVersion(SemanticVersion.newBuilder().major(1).minor(0).patch(0).build())
                .build();
    }

    @Override
    public void init(final BlockNodeContext context, final ServiceBuilder serviceBuilder) {
        context.blockMessaging().registerVerifiedBlockHandler(this, false, name());
        LOGGER.log(Level.INFO, "Block logger initialized");
    }

    @Override
    public void start() {
        LOGGER.log(Level.INFO, "Block logger started");
    }

    @Override
    public void stop() {
        LOGGER.log(Level.INFO, "Block logger stopped");
    }

    @Override
    public void handleVerifiedBlock(final VerifiedBlockEvent event) {
        final long transactions = event.block().blockItems().stream()
                .filter(BlockItemUnparsed::hasSignedTransaction)
                .count();
        LOGGER.log(Level.INFO, "Verified block {0} from {1} with {2} transactions",
                event.blockNumber(), event.source(), transactions);
    }
}
```

- `init` registers the handler with the messaging facility.
- `start` is where a plugin starts its own threads, and `stop` is where it stops them. The example has no threads of its own, so it only logs.
- `registerVerifiedBlockHandler` takes the handler, a hint that the handler is CPU-intensive (`true`) or IO-intensive (`false`), and a name for the handler's thread and logs.
- The handler runs on its own thread and receives every verified block. Once the Verified Block Ring Buffer is full, a slow handler holds back verification, so keep it fast and move slow work to your own thread.
- `event.block().blockItems()` returns the items of the block. Each item holds the protobuf bytes of one block item, such as a block header or a signed transaction. To read the fields of an item, parse its bytes with the matching class, for example `BlockHeader.PROTOBUF.parse(item.blockHeaderOrThrow())`. These classes come with the plugin API.

For everything else a plugin can use, such as metrics and its own gRPC or HTTP service, see the plugin API in [`block-node/spi-plugins`](https://github.com/hiero-ledger/hiero-block-node/tree/main/block-node/spi-plugins/src/main/java/org/hiero/block/node/spi). The official plugins in [`block-node/`](https://github.com/hiero-ledger/hiero-block-node/tree/main/block-node) are working examples. These links show the latest code, so switch to the release tag that matches your Block Node version.

### Add settings (optional)

Most plugins do not need settings. If yours does, read them with your own mechanism, such as environment variables, rather than the Block Node's configuration API. The Block Node also reads its own settings from environment variables, so give yours a prefix that no Block Node setting uses. The Block Node settings are in [Configuration](./configuration.md). With the Helm chart, set them with `blockNode.config` in the values file:

```yaml
blockNode:
  config:
    BLOCK_LOGGER_SETTING: "value"
```

## Step 4: Declare the module

The Block Node discovers plugins as Java module services. Create `src/main/java/module-info.java`:

```java
module com.example.blocklogger {
    requires org.hiero.block.node.spi;

    provides org.hiero.block.node.spi.BlockNodePlugin with
            com.example.blocklogger.BlockLoggerPlugin;
}
```

- `provides ... BlockNodePlugin` registers the plugin. The Block Node loads every plugin it finds this way.
- Use your own package names. Java does not allow two modules to contain the same package, so the Block Node does not load a plugin that reuses one of its packages.

## Step 5: Build the plugin

Build the plugin JAR with your build tool. This guide calls it `block-logger-plugin-1.0.0.jar`. With the [example Gradle setup](#appendix-example-gradle-setup), the JAR is in `build/libs/`. Then check that the JAR is a module that provides the plugin:

```bash
jar --describe-module --file=/path/to/block-logger-plugin-1.0.0.jar
```

The output includes:

```text
provides org.hiero.block.node.spi.BlockNodePlugin with com.example.blocklogger.BlockLoggerPlugin
```

Test the plugin's logic with your own unit tests. The Block Node's own plugin test fixtures are not published to Maven Central.

### Plugins that use other libraries

If the plugin uses other libraries, deploy their JARs with the plugin JAR, in the same plugins folder. The Block Node loads them as Java modules. If the Block Node already uses a library, build the plugin against the Block Node's version of it. What happens to your copy depends on where the Block Node's version is:

- In the Block Node application: the Block Node uses its own version and ignores your copy.
- In an official plugin: the Block Node copies the official plugin's libraries into the plugins folder at startup. A second version of the same library in the folder stops the Block Node from starting.

## Step 6: Test the plugin on a local network

This step runs a local network with Solo and mounts the Block Node's plugins folder from your machine. You deploy the plugin by copying its JAR into that folder, and update it the same way while you work on the code. Run all the commands in this step from the same directory, in the same shell.

For background on the Solo commands, see the Solo [Manual Deployment](https://solo.hiero.org/docs/advanced-solo-setup/network-deployments/manual-deployment/) documentation.

1. Set shell variables for the values you reuse across commands:

   ```bash
   export SOLO_CLUSTER_NAME="solo"
   export SOLO_NAMESPACE="solo-deployment"
   export SOLO_CLUSTER_SETUP_NAMESPACE="solo-cluster"
   export SOLO_DEPLOYMENT="solo-deployment"
   export BLOCK_NODE_VERSION="<version>"  # The version you compile against
   ```
2. Create a folder for the plugins, and a kind cluster that mounts it:

   ```bash
   mkdir -p plugins
   cat > kind-config.yaml <<EOF
   kind: Cluster
   apiVersion: kind.x-k8s.io/v1alpha4
   nodes:
     - role: control-plane
       extraMounts:
         - hostPath: ${PWD}/plugins
           containerPath: /mnt/block-node-plugins
   EOF
   kind create cluster -n "${SOLO_CLUSTER_NAME}" --config kind-config.yaml
   ```

   The Block Node runs as user ID `2000` and copies its own plugins into this folder at startup. On Linux, make the folder writable by both you and the Block Node, for example with `chmod 777 plugins`.

3. Create `block-node-values.yaml`, which runs the Block Node image that contains the official plugins and uses the mounted folder as its plugins folder:

   ```yaml
   image:
     repository: ghcr.io/hiero-ledger/hiero-block-node-full
   plugins:
     source: image
   blockNode:
     persistence:
       plugins:
         pv:
           path: /mnt/block-node-plugins
   ```
4. Deploy the network:

   ```bash
   solo cluster-ref config connect --cluster-ref kind-${SOLO_CLUSTER_NAME} --context kind-${SOLO_CLUSTER_NAME}
   solo deployment config create -n "${SOLO_NAMESPACE}" --deployment "${SOLO_DEPLOYMENT}"
   solo deployment cluster attach --deployment "${SOLO_DEPLOYMENT}" --cluster-ref kind-${SOLO_CLUSTER_NAME} --num-consensus-nodes 1
   solo keys consensus generate --gossip-keys --tls-keys --deployment "${SOLO_DEPLOYMENT}"
   solo cluster-ref config setup --cluster-setup-namespace "${SOLO_CLUSTER_SETUP_NAMESPACE}"
   solo block node add --deployment "${SOLO_DEPLOYMENT}" --cluster-ref kind-${SOLO_CLUSTER_NAME} \
     --block-node-version "${BLOCK_NODE_VERSION}" -f block-node-values.yaml
   solo consensus network deploy --deployment "${SOLO_DEPLOYMENT}"
   solo consensus node setup --deployment "${SOLO_DEPLOYMENT}"
   solo consensus node start --deployment "${SOLO_DEPLOYMENT}"
   ```

   Add the Block Node before you deploy the Consensus Node, so that the Consensus Node streams its blocks to it. Solo runs the Block Node in the pod `block-node-1-0`. To check that it is running, run `kubectl get pods -n "${SOLO_NAMESPACE}"`.

5. Copy the plugin JAR, and the JARs of any libraries it uses, into the folder. Then restart the Block Node pod to load the plugin, and wait until it is ready:

   ```bash
   cp /path/to/block-logger-plugin-1.0.0.jar plugins/
   kubectl delete pod block-node-1-0 -n "${SOLO_NAMESPACE}"
   kubectl wait --for=condition=Ready pod/block-node-1-0 -n "${SOLO_NAMESPACE}" --timeout=300s
   ```

   Kubernetes recreates the pod, and the Block Node loads the plugin at startup.

6. Check the Block Node log:

   ```bash
   kubectl logs block-node-1-0 -n "${SOLO_NAMESPACE}" | grep -E 'block-logger|BlockLoggerPlugin'
   ```

   The Block Node lists the plugin by its name, then the plugin logs its own messages. The `Verified block` lines appear once the Consensus Node streams blocks to the Block Node:

   ```text
   [org.hiero.block.node.app.BlockNodeApp <init>]     block-logger
   [com.example.blocklogger.BlockLoggerPlugin init] Block logger initialized
   [com.example.blocklogger.BlockLoggerPlugin start] Block logger started
   [com.example.blocklogger.BlockLoggerPlugin handleVerifiedBlock] Verified block 11 from PUBLISHER with 2 transactions
   ```
7. To update the plugin, rebuild it, copy the new JAR over the old one, and restart the pod as in sub-step 5. To remove it, delete the JAR and restart the pod.
8. When you are done, delete the local network:

   ```bash
   solo block node destroy --deployment "${SOLO_DEPLOYMENT}"
   solo consensus network destroy --deployment "${SOLO_DEPLOYMENT}" --force
   kind delete cluster -n "${SOLO_CLUSTER_NAME}"
   ```

## Step 7: Deploy the plugin to a Block Node

A plugin runs inside the Block Node process, with access to everything the plugin API provides, including the blocks, the configuration, and the network services. Install only plugins that you trust.

On a Block Node installed with the Helm chart, deploy the plugin in one of these ways:

- Publish the plugin to a Maven repository and list it under `plugins.thirdParty`. See [Third-party plugins (Maven-resolvable)](./configuration.md#third-party-plugins-maven-resolvable).
- Put the plugin JAR, and the JARs of the libraries it uses, into the plugins folder yourself, with an init container or a volume that you fill. See [Non-Maven plugins (manual JAR placement)](./configuration.md#non-maven-plugins-manual-jar-placement).

For how the Block Node selects and loads plugins, see [Plugin System](./architecture/plugins.md#deployment-configuration). After you deploy the plugin, check the Block Node log as in [Step 6](#step-6-test-the-plugin-on-a-local-network), with the pod name and namespace of your Block Node.

Before you upgrade the Block Node, build the plugin against the new version, test it, and deploy the new JAR.

## Troubleshooting

|                                                      Symptom                                                      |                                                                         Likely cause                                                                         |                                                                      Resolution                                                                       |
|-------------------------------------------------------------------------------------------------------------------|--------------------------------------------------------------------------------------------------------------------------------------------------------------|-------------------------------------------------------------------------------------------------------------------------------------------------------|
| The Block Node log does not list the plugin                                                                       | The JAR is not in the plugins folder, `module-info.java` does not provide `BlockNodePlugin`, or the plugin uses a package that the Block Node also contains. | Check the folder and the `jar --describe-module` output ([Step 5](#step-5-build-the-plugin)). Use package names that the Block Node does not contain. |
| The Block Node exits at startup with `Permission denied` or `ERROR: could not copy plugin` for the plugins folder | User ID `2000` cannot write to the plugins folder.                                                                                                           | Make the folder writable by user ID `2000`, then restart the pod.                                                                                     |
| The Block Node exits at startup with `FindException: Module <name> not found, required by <your module>`          | A library that the plugin uses is not in the plugins folder.                                                                                                 | Copy the JAR of the library into the plugins folder, then restart the pod.                                                                            |
| The Block Node exits at startup with `FindException: Two versions of module <name> found`                         | The plugins folder contains two versions of a library, for example your copy and the one that the Block Node copies for an official plugin.                  | Remove your copy, build the plugin against the version that the Block Node copies, then restart the pod.                                              |
| The plugin loads but logs no blocks                                                                               | No blocks pass verification on this Block Node.                                                                                                              | Check that the Consensus Node streams to the Block Node and that verification succeeds. See [Troubleshooting](./troubleshooting.md).                  |

## Appendix: Example Gradle setup

This is one way to set up the project with Gradle. Any Java build tool works.

`settings.gradle.kts`:

```kotlin
rootProject.name = "block-logger-plugin"
```

`build.gradle.kts`:

```kotlin
plugins { `java-library` }

group = "com.example"
version = "1.0.0"

val blockNodeVersion = "<version>" // The version of the Block Node you deploy to.

repositories { mavenCentral() }

dependencies {
    // Provided by the Block Node at runtime, so compile against it only.
    compileOnly("org.hiero.block-node:spi-plugins:$blockNodeVersion")
}

tasks.withType<JavaCompile>().configureEach { options.release = 25 }
```

Run `gradle build`. The JAR is in `build/libs/`.
