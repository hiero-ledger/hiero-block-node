// SPDX-License-Identifier: Apache-2.0
plugins { id("org.hiero.gradle.module.library") }

description = "Hiero Block Node Blocks Publisher Service"

// Remove the following line to enable all 'javac' lint checks that we have turned on by default
// and then fix the reported issues.
tasks.withType<JavaCompile>().configureEach { options.compilerArgs.add("-Xlint:-exports") }

tasks.withType<Test>().configureEach {
    providers.systemProperty("publishModel.traceDir").orNull?.let {
        systemProperty("publishModel.traceDir", it)
    }
}

mainModuleInfo {
    runtimeOnly("com.hedera.pbj.grpc.helidon.config")
    runtimeOnly("com.swirlds.config.impl")
    runtimeOnly("io.helidon.logging.jul")
    runtimeOnly("org.apache.logging.log4j.slf4j2.impl")
}

testModuleInfo {
    requires("org.hiero.block.node.app.test.fixtures")
    requires("java.logging")
    requires("org.assertj.core")
    requires("org.junit.jupiter.api")
    requires("org.junit.jupiter.params")
}
