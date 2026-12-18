// SPDX-License-Identifier: Apache-2.0
plugins {
    id("org.hiero.gradle.module.library")
    id("org.hiero.gradle.feature.benchmark")
}

description = "Hiero Block Node Plugin SPI"

// Remove the following line to enable all 'javac' lint checks that we have turned on by default
// and then fix the reported issues.
tasks.withType<JavaCompile>().configureEach { options.compilerArgs.add("-Xlint:-exports") }

mainModuleInfo {
    runtimeOnly("com.hedera.pbj.grpc.helidon.config")
    runtimeOnly("com.swirlds.config.impl")
    runtimeOnly("io.helidon.logging.jul")
    runtimeOnly("org.apache.logging.log4j.slf4j2.impl")
}

testModuleInfo {
    requires("com.github.luben.zstd_jni")
    requires("org.junit.jupiter.api")
    requires("org.junit.jupiter.params")
}

jmhModuleInfo {
    requires("org.hiero.block.node.spi")
    requires("jmh.core")
}
