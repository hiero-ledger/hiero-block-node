// SPDX-License-Identifier: Apache-2.0
import java.lang.module.ModuleFinder
import java.nio.file.Files
import java.nio.file.Path

plugins {
    id("org.hiero.gradle.module.library")
    id("org.hiero.gradle.feature.test-fixtures")
    id("application")
}

description = "Hiero Block Node Server App"

// Remove the following line to enable all 'javac' lint checks that we have turned on by default
// and then fix the reported issues.
tasks.withType<JavaCompile>().configureEach { options.compilerArgs.add("-Xlint:-exports") }

tasks.startScripts {
    val selectPluginsSnippet = layout.projectDirectory.file("start-script/select-plugins.sh")
    inputs.file(selectPluginsSnippet)
    classpath = files()
    doLast {
        unixScript.writeText(
            unixScript.readText().replace("MODULE_PATH=\n", selectPluginsSnippet.asFile.readText())
        )
    }
}

distributions {
    main {
        contents {
            val pluginsDir = layout.buildDirectory.dir("tmp/plugins")
            val coreModulesDir = layout.buildDirectory.dir("tmp/core-modules")

            from(pluginsDir) { into("plugins") }
            from(coreModulesDir) { into("lib") }
        }
    }
}

tasks.distTar {
    val pluginsDir = layout.buildDirectory.dir("tmp/plugins")
    val coreModulesDir = layout.buildDirectory.dir("tmp/core-modules")
    val runtimeJars: FileCollection = configurations.runtimeClasspath.get()

    doFirst {
        // Create an empty plugins directory with a .keep file so it exists in the distribution
        val dir = pluginsDir.get().asFile
        dir.mkdirs()
        File(dir, ".keep").writeText("")

        // Generate .core-modules.txt listing every Java package in core jars.
        // The resolve-plugins init container (Helm chart) uses this to skip any
        // Maven-resolved jar whose packages already exist in core, preventing JPMS
        // split-package errors.  Package-level comparison is more robust than jar-name
        // or module-name matching because Gradle patches certain jars with a -module
        // suffix that changes their JPMS module name (e.g. resource-loader becomes
        // com.goterl.resourceloader instead of the automatic module name resource.loader).
        val jarPaths: List<java.nio.file.Path> = runtimeJars.files.map { it.toPath() }
        @Suppress("SpreadOperator")
        val moduleFinder: ModuleFinder = ModuleFinder.of(*jarPaths.toTypedArray())
        val corePackages: List<String> =
            moduleFinder.findAll().flatMap { it.descriptor().packages() }.sorted()
        require(corePackages.isNotEmpty()) {
            ".core-modules.txt would be empty — no packages found in runtime classpath"
        }
        val moduleDir = coreModulesDir.get().asFile
        moduleDir.mkdirs()
        File(moduleDir, ".core-modules.txt").writeText(corePackages.joinToString("\n") + "\n")
        logger.lifecycle("Generated .core-modules.txt with ${corePackages.size} packages")
    }
}

// Extract the distribution tar into build/distributions/ so Docker can COPY the
// directory directly. UBI-minimal's tar fails under QEMU emulation on linux/arm64.
val extractDistForDocker =
    tasks.register<Copy>("extractDistForDocker") {
        dependsOn(tasks.distTar)
        from(tarTree(tasks.distTar.flatMap { it.archiveFile }))
        into(layout.buildDirectory.dir("distributions"))
    }

tasks.distTar { finalizedBy(extractDistForDocker) }

application {
    mainModule = "org.hiero.block.node.app"
    mainClass = "org.hiero.block.node.app.BlockNodeApp"
}

// Core runtime dependencies only - NO plugins
// Plugins are loaded dynamically from the plugins directory at runtime
mainModuleInfo {
    runtimeOnly("com.hedera.pbj.grpc.helidon.config")
    runtimeOnly("com.swirlds.config.impl")
    runtimeOnly("org.hiero.metrics.openmetrics.httpserver")
    runtimeOnly("io.helidon.logging.jul")
}

// Authoritative list of block node plugins. When adding a new plugin, add it here
// and in testModuleInfo below. See docs/block-node/architecture/plugins.md for details.

val blockNodePlugins: Configuration by configurations.creating {
    // Other projects (e.g. suites) can depend on this configuration's artifacts
    isCanBeConsumed = true
    // This configuration can be resolved into actual jar files
    isCanBeResolved = true
    // Include transitive dependencies (e.g. gRPC, Helidon) alongside direct plugin jars
    isTransitive = true
}

// If you want to test locally with a new plugin or without some plugins, comment or add them here.
dependencies {
    // Version constraints for transitive dependency resolution
    blockNodePlugins(platform(project(":hiero-dependency-versions")))

    // Facilities
    blockNodePlugins(project(":facility-app-state"))
    blockNodePlugins(project(":facility-messaging"))

    // Services
    blockNodePlugins(project(":health"))
    blockNodePlugins(project(":server-status"))
    blockNodePlugins(project(":block-access-service"))
    blockNodePlugins(project(":stream-publisher"))
    blockNodePlugins(project(":stream-subscriber"))
    blockNodePlugins(project(":roster-bootstrap-tss"))
    blockNodePlugins(project(":roster-bootstrap-rsa"))
    blockNodePlugins(project(":block-verification"))

    // Storage
    blockNodePlugins(project(":blocks-file-recent"))
    blockNodePlugins(project(":blocks-file-historic"))

    // Cloud storage
    blockNodePlugins(project(":cloud-storage-archive"))
    blockNodePlugins(project(":cloud-storage-download"))
    blockNodePlugins(project(":cloud-storage-expanded"))

    // Extended functionality
    blockNodePlugins(project(":backfill"))
    blockNodePlugins(project(":real-time-block-subscribe-plugin"))
}

val catalogPluginPaths: List<String> =
    blockNodePlugins.dependencies.withType<ProjectDependency>().map { it.path } -
        ":hiero-dependency-versions"

val coreRuntimeClasspath: Configuration = configurations.runtimeClasspath.get()

// Resolved like runtimeClasspath so core jars can be dropped by module name.
val pluginCatalogClasspaths: Map<String, FileCollection> = catalogPluginPaths.associate { path ->
    val pluginName = path.substringAfterLast(":")
    val catalogConfiguration =
        configurations.create("pluginCatalog-$pluginName") {
            isCanBeConsumed = false
            coreRuntimeClasspath.attributes.keySet().forEach { key ->
                @Suppress("UNCHECKED_CAST") val attribute = key as Attribute<Any>
                attributes.attributeProvider(
                    attribute,
                    provider { coreRuntimeClasspath.attributes.getAttribute(attribute)!! },
                )
            }
            shouldResolveConsistentlyWith(coreRuntimeClasspath)
        }
    dependencies {
        add(catalogConfiguration.name, platform(project(":hiero-dependency-versions")))
        add(catalogConfiguration.name, project(path))
    }
    pluginName to catalogConfiguration.incoming.files
}

/** Sets block node storage environment variables for the given data directory. */
fun JavaExec.configureBlockNodeEnvironment(serverDataDir: Directory) {
    environment("FILES_HISTORIC_ROOT_PATH", "${serverDataDir}/files-historic")
    environment("FILES_RECENT_LIVE_ROOT_PATH", "${serverDataDir}/files-live")
    environment("FILES_RECENT_UNVERIFIED_ROOT_PATH", "${serverDataDir}/files-unverified")
    environment(
        "VERIFICATION_ALL_BLOCKS_HASHER_FILE_PATH",
        "${serverDataDir}/verification/rootHashOfAllPreviousBlocks.bin",
    )
}

/**
 * Configures a JavaExec task to run the block node with plugins. Plugin jars are added to the
 * classpath so Gradle's inferModulePath places them on the module path alongside core runtime jars.
 */
fun JavaExec.configureWithPlugins(pluginFiles: FileCollection, cleanStorage: Boolean = false) {
    group = "application"
    modularity.inferModulePath = true

    val serverDataDir = layout.buildDirectory.get().dir("block-node-storage")

    classpath = sourceSets["main"].runtimeClasspath + pluginFiles

    if (cleanStorage) {
        doFirst {
            val storageDir = serverDataDir.asFile
            if (storageDir.exists()) {
                storageDir.deleteRecursively()
            }
        }
    }

    configureBlockNodeEnvironment(serverDataDir)
}

// Configure the default 'run' task from the application plugin to use all plugins
tasks.named<JavaExec>("run") {
    description = "Run the block node with all plugins"
    configureWithPlugins(blockNodePlugins.incoming.files)
}

// Run with all plugins and clean storage
tasks.register<JavaExec>("runWithCleanStorage") {
    description = "Run the block node with all plugins, deleting storage first"
    mainClass = application.mainClass
    mainModule = application.mainModule
    configureWithPlugins(blockNodePlugins.incoming.files, cleanStorage = true)
}

testModuleInfo {
    requires("org.hiero.block.node.app.state")
    requires("org.hiero.block.node.app.test.fixtures")
    requires("io.helidon.builder.api")
    requires("org.assertj.core")
    requires("org.junit.jupiter.api")
    requires("org.junit.jupiter.params")
    requires("org.mockito")

    runtimeOnly("org.hiero.block.node.access.service")
    runtimeOnly("org.hiero.block.node.backfill")
    runtimeOnly("org.hiero.block.node.block.verification")
    runtimeOnly("org.hiero.block.node.blocks.files.historic")
    runtimeOnly("org.hiero.block.node.blocks.files.recent")
    runtimeOnly("org.hiero.block.node.cloud.storage.archive")
    runtimeOnly("org.hiero.block.node.cloud.storage.download")
    runtimeOnly("org.hiero.block.node.cloud.storage.expanded")
    runtimeOnly("org.hiero.block.node.health")
    runtimeOnly("org.hiero.block.node.messaging")
    runtimeOnly("org.hiero.block.node.realtimeblocksubscribe")
    runtimeOnly("org.hiero.block.node.roster.bootstrap.rsa")
    runtimeOnly("org.hiero.block.node.roster.bootstrap.tss")
    runtimeOnly("org.hiero.block.node.server.status")
    runtimeOnly("org.hiero.block.node.stream.publisher")
    runtimeOnly("org.hiero.block.node.stream.subscriber")

    // Plugins needed for integration tests (e.g., testMain which starts the full app)
    exportsTo("com.swirlds.config.impl")
}

// Copy the RSA bootstrap fixture into build/tmp so tests can read from (and write to) a
// writable path that is consistent with other test data paths (appStateDataFilePath etc.).
val copyRsaTestFixture =
    tasks.register<Copy>("copyRsaTestFixture") {
        description = "Copies the RSA bootstrap test fixture into build/tmp/data/config/"
        from(
            layout.projectDirectory.file("src/test/resources/data/config/rsa-bootstrap-roster.json")
        )
        into(layout.buildDirectory.dir("tmp/data/config"))
    }

tasks.named("test") { dependsOn(copyRsaTestFixture) }

// =============================================================================
// Docker Tasks
// =============================================================================
// Single barebone Docker image - plugins are mounted or downloaded at deployment time.

val dockerProjectRootDirectory: Directory = layout.projectDirectory.dir("docker")
val dockerBuildRootDirectory: Directory = layout.buildDirectory.dir("docker").get()
// The Helm chart holds the one copy of the shared dashboards; the docker-compose Grafana gets them
// at staging time.
val sharedDashboardsDirectory: Directory =
    layout.projectDirectory.dir("../../charts/block-node-server/dashboards/block-node")

val copyDockerFolder: TaskProvider<Copy> =
    tasks.register<Copy>("copyDockerFolder") {
        description =
            "Copies the docker folder and the shared Grafana dashboards to the build root directory"
        group = "docker"

        // Copy never removes stale outputs; dashboards left from an older layout would duplicate
        // UIDs.
        val stagedDashboardsDir: File = dockerBuildRootDirectory.dir("metrics/dashboards").asFile
        doFirst { stagedDashboardsDir.deleteRecursively() }
        from(dockerProjectRootDirectory)
        from(sharedDashboardsDirectory) { into("metrics/dashboards/block-node") }
        into(dockerBuildRootDirectory)
    }

val createDockerImage: TaskProvider<Exec> =
    tasks.register<Exec>("createDockerImage") {
        description = "Creates the barebone Docker image of the Block Node Server (no plugins)"
        group = "docker"

        dependsOn(copyDockerFolder, tasks.assemble)
        workingDir(dockerBuildRootDirectory)
        commandLine("sh", "-c", "./docker-build.sh ${project.version}")
    }

// Task to prepare plugins for local docker-compose deployment
val prepareDockerPlugins =
    tasks.register("prepareDockerPlugins") {
        description = "Copies all plugin jars to the docker plugins directory for local development"
        group = "docker"

        val pluginFiles: FileCollection = blockNodePlugins.incoming.files
        val coreFiles: FileCollection = sourceSets["main"].runtimeClasspath
        val outputDir: File = dockerBuildRootDirectory.dir("plugins").asFile

        inputs.files(pluginFiles)
        inputs.files(coreFiles)
        outputs.dir(outputDir)

        dependsOn(copyDockerFolder)

        doLast {
            // Normalize jar names by stripping Gradle's "-module" suffix so that
            // e.g. "lazysodium-java-5.1.4-module.jar" (core) matches
            // "lazysodium-java-5.1.4.jar" (plugin transitive dep).
            // NOTE: This filtering logic is duplicated in tools-and-tests/suites/build.gradle.kts
            // (prepareTestPlugins task). Keep both in sync when changing.
            val normalizeJarName = { name: String -> name.replace("-module.jar", ".jar") }
            val coreJarNames: Set<String> =
                coreFiles.files.map { normalizeJarName(it.name) }.toSet()
            outputDir.deleteRecursively()
            outputDir.mkdirs()
            pluginFiles.files
                .filter { normalizeJarName(it.name) !in coreJarNames }
                .forEach { jar -> jar.copyTo(File(outputDir, jar.name), overwrite = true) }
        }
    }

val assemblePluginCatalog =
    tasks.register("assemblePluginCatalog") {
        description = "Assembles one directory per plugin with its non-core dependencies"
        group = "docker"

        val coreFiles: FileCollection = configurations.runtimeClasspath.get()
        val pluginClasspaths: Map<String, FileCollection> = pluginCatalogClasspaths
        val outputDir: File = layout.buildDirectory.dir("plugin-catalog").get().asFile
        val catalogVersion: String = project.version.toString()

        inputs.property("version", catalogVersion)
        inputs.files(coreFiles).withPropertyName("core")
        pluginClasspaths.forEach { (plugin, files) ->
            inputs.files(files).withPropertyName("plugin.$plugin")
        }
        outputs.dir(outputDir)

        doLast {
            @Suppress("SpreadOperator")
            val coreModules =
                ModuleFinder.of(*coreFiles.files.map { it.toPath() }.toTypedArray()).findAll().map {
                    it.descriptor()
                }
            val coreModuleNames: Set<String> = coreModules.map { it.name() }.toSet()
            val corePackages: Set<String> = coreModules.flatMap { it.packages() }.toSet()
            val jarByModule = mutableMapOf<String, String>()
            val copiedJars = mutableMapOf<File, Path>()

            outputDir.deleteRecursively()
            pluginClasspaths.forEach { (plugin, files) ->
                val pluginDir = File(outputDir, plugin).apply { mkdirs() }
                files.files.forEach { jar ->
                    val module = ModuleFinder.of(jar.toPath()).findAll().single().descriptor()
                    if (module.name() in coreModuleNames) return@forEach
                    val overlap = module.packages().intersect(corePackages)
                    require(overlap.isEmpty()) {
                        "$plugin: ${jar.name} (${module.name()}) contains packages already in core: $overlap"
                    }
                    val previous = jarByModule.putIfAbsent(module.name(), jar.name)
                    require(previous == null || previous == jar.name) {
                        "$plugin: module ${module.name()} resolved to both $previous and ${jar.name}"
                    }
                    val target = File(pluginDir, jar.name).toPath()
                    val firstCopy = copiedJars[jar]
                    if (firstCopy == null) {
                        Files.copy(jar.toPath(), target)
                        copiedJars[jar] = target
                    } else {
                        Files.createLink(target, firstCopy)
                    }
                }
            }
            File(outputDir, ".manifest")
                .writeText(
                    "version=$catalogVersion\nplugins=${pluginClasspaths.keys.sorted().joinToString(",")}\n"
                )
            logger.lifecycle(
                "Assembled plugin catalog: ${pluginClasspaths.size} plugins, ${copiedJars.size} unique jars"
            )
        }
    }

createDockerImage.configure { dependsOn(prepareDockerPlugins, assemblePluginCatalog) }

tasks.register<Exec>("startDockerContainer") {
    description = "Starts the docker container of the Block Node Server for the current version"
    group = "docker"

    dependsOn(createDockerImage, prepareDockerPlugins)
    workingDir(dockerBuildRootDirectory)
    commandLine(
        "sh",
        "-c",
        "./update-env.sh ${project.version} false false && docker compose -p block-node up -d",
    )
}

tasks.register<Exec>("startDockerContainerDebug") {
    description = "Starts the docker container with debug enabled"
    group = "docker"

    dependsOn(createDockerImage, prepareDockerPlugins)
    workingDir(dockerBuildRootDirectory)
    commandLine(
        "sh",
        "-c",
        "./update-env.sh ${project.version} true false && docker compose -p block-node up -d",
    )
}

tasks.register<Exec>("stopDockerContainer") {
    description = "Stops running docker containers of the Block Node Server"
    group = "docker"

    dependsOn(copyDockerFolder)
    workingDir(dockerBuildRootDirectory)
    commandLine("sh", "-c", "docker compose -p block-node stop")
}
