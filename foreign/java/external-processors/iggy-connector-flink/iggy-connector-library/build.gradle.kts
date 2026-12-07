/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

plugins {
    id("iggy.java-library-conventions")
}

dependencies {
    // Iggy SDK - use local project when building within Iggy repository
    api(project(":iggy"))

    // Flink dependencies (provided - not bundled with connector)
    compileOnly(libs.flink.connector.base)
    compileOnly(libs.flink.streaming.java)
    compileOnly(libs.flink.table.common)
    compileOnly(libs.flink.table.api.java.bridge)

    // Serialization support
    implementation(libs.jackson.databind)

    // Logging
    compileOnly(libs.slf4j.api)

    // Testing
    testImplementation(libs.flink.test.utils)
    testImplementation(libs.flink.runtime.tests) { artifact { classifier = "tests" } }
    testImplementation(libs.flink.table.common)
    testImplementation(libs.flink.table.api.java.bridge)
    testImplementation(libs.flink.json)
    testImplementation(libs.flink.csv)
    testRuntimeOnly(libs.flink.table.planner.loader)
    testRuntimeOnly(libs.flink.table.runtime)
    testImplementation(platform(libs.junit.bom))
    testImplementation(libs.bundles.testing)
    testRuntimeOnly(libs.slf4j.simple)
}

// End-to-end tests against Iggy servers and a Flink cluster run from their own binaries. They take minutes and
// need both installed, so `check` compiles them but only the `e2eTest` task runs them.
val e2eTest: SourceSet by sourceSets.creating

dependencies {
    "e2eTestImplementation"(project(":iggy-connector-library"))
    "e2eTestImplementation"(libs.jackson.databind)
    "e2eTestImplementation"(platform(libs.junit.bom))
    "e2eTestImplementation"(libs.bundles.testing)
    "e2eTestCompileOnly"(libs.flink.streaming.java)
    "e2eTestCompileOnly"(libs.flink.connector.base)
    "e2eTestRuntimeOnly"(libs.slf4j.simple)
}

// The connector with its dependencies, for the lib/ directory of the Flink cluster. Flink's own jars there provide
// Flink and the logging, so neither goes in.
val e2eConnectorJar by tasks.registering(Jar::class) {
    archiveClassifier.set("e2e-all")
    from(sourceSets.main.get().output)
    from({ configurations.runtimeClasspath.get().filter { it.name.endsWith(".jar") }.map { zipTree(it) } }) {
        exclude("META-INF/*.SF", "META-INF/*.DSA", "META-INF/*.RSA", "META-INF/MANIFEST.MF")
        exclude("module-info.class", "META-INF/versions/*/module-info.class", "org/slf4j/**")
    }
    duplicatesStrategy = DuplicatesStrategy.EXCLUDE
}

// The DataStream job that the tests submit with `flink run`. The connector comes from the cluster's lib/.
val e2eJobJar by tasks.registering(Jar::class) {
    archiveClassifier.set("e2e-job")
    from(e2eTest.output) {
        include("org/apache/iggy/connector/flink/e2e/job/**")
    }
}

tasks.register<Test>("e2eTest") {
    description = "Runs the connector against Iggy servers and a Flink cluster: needs IGGY_SERVER_BINARY and FLINK_HOME."
    group = "verification"
    testClassesDirs = e2eTest.output.classesDirs
    classpath = e2eTest.runtimeClasspath
    dependsOn(e2eConnectorJar, e2eJobJar)
    // The job classes need Flink, which only the cluster provides.
    exclude("org/apache/iggy/connector/flink/e2e/job/**")
    outputs.upToDateWhen { false }
    setFinalizedBy(emptyList<Any>())
    extensions.configure<JacocoTaskExtension> { isEnabled = false }
    testLogging {
        events(
            org.gradle.api.tasks.testing.logging.TestLogEvent.PASSED,
            org.gradle.api.tasks.testing.logging.TestLogEvent.SKIPPED,
            org.gradle.api.tasks.testing.logging.TestLogEvent.FAILED,
        )
        showStandardStreams = true
    }

    val settings = mapOf(
        "IGGY_SERVER_BINARY" to "iggyServerBinary",
        "FLINK_HOME" to "flinkHome",
        "IGGY_E2E_JAVA_HOME" to "e2eJavaHome",
    ).mapValues { (variable, property) ->
        (findProperty(property) as String?) ?: System.getenv(variable)
    }
    settings.forEach { (variable, value) -> if (value != null) environment(variable, value) }
    systemProperty("iggy.e2e.connectorJar", e2eConnectorJar.get().archiveFile.get().asFile.absolutePath)
    systemProperty("iggy.e2e.jobJar", e2eJobJar.get().archiveFile.get().asFile.absolutePath)
    systemProperty("iggy.e2e.runRoot", layout.buildDirectory.dir("e2e-runs").get().asFile.absolutePath)
    doFirst {
        val missing = settings.filterKeys { it != "IGGY_E2E_JAVA_HOME" }.filterValues { it == null }.keys
        if (missing.isNotEmpty()) {
            logger.lifecycle("e2eTest: $missing not set, the end-to-end tests are skipped. See scripts/run-e2e.sh.")
        }
    }
}

publishing {
    publications {
        named<MavenPublication>("maven") {
            artifactId = "flink-connector"

            pom {
                name = "Apache Iggy - Flink Connector"
                description = "Apache Iggy connector library supporting Apache Flink"
            }
        }
    }
}
