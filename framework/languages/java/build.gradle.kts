import java.util.Base64
import org.gradle.api.publish.PublishingExtension
import org.gradle.api.publish.maven.MavenPublication
import org.gradle.plugins.signing.SigningExtension

plugins {
    idea
    id("org.jetbrains.kotlin.jvm") apply false
    kotlin("plugin.spring")
    id("dev.detekt") version "2.0.0-alpha.3" apply false
}

// The single place that names the fetched zlink-wire folder (scripts/wire/fetch-wire.sh).
val zlinkWireDir = layout.projectDirectory.dir("../../runtime/wire").asFile
extra["zlinkWireDir"] = zlinkWireDir

val singleWorker = providers.environmentVariable("ZLINK_SINGLE_WORKER").orNull == "true"

// -Pzlink.testShard=<i>/<n> runs only shard i of the zlink-framework-core test classes; CI gives
// each shard to its own machine (scripts/ci/framework-java-test.sh). Without it every class runs.
val coreTestShard = providers.gradleProperty("zlink.testShard").orNull?.let { value ->
    val (index, count) = requireNotNull(Regex("""(\d+)/(\d+)""").matchEntire(value)) {
        "zlink.testShard must be <i>/<n>, but was '$value'"
    }.destructured.let { (i, n) -> i.toInt() to n.toInt() }
    require(index < count) { "zlink.testShard must satisfy 0 <= i < n, but was '$value'" }
    index to count
}

group = "systems.zlink"
version = providers.fileContents(layout.projectDirectory.file("VERSION"))
    .asText
    .map { contents ->
        requireNotNull(
            Regex("""ZLINK_FRAMEWORK_VERSION=([0-9]+\.[0-9]+\.[0-9]+)""")
                .matchEntire(contents.trim())
        ) { "FRAMEWORK_VERSION must contain exactly ZLINK_FRAMEWORK_VERSION=X.Y.Z" }
            .groupValues[1]
    }
    .get()

idea {
    module {
        name = "zlink-framework-java"
    }
}

val junitVersion = "5.10.2"
val testEventsClasspath = configurations.create("testEventsClasspath")
dependencies {
    add(testEventsClasspath.name, platform("org.junit:junit-bom:$junitVersion"))
    add(testEventsClasspath.name, "org.junit.platform:junit-platform-launcher")
}
val compileTestEvents by tasks.registering(JavaCompile::class) {
    source("gradle/test-events/src/main/java")
    classpath = testEventsClasspath
    sourceCompatibility = gradle.extensions.extraProperties["zlink.javaLanguageVersion"].toString()
    targetCompatibility = sourceCompatibility
    destinationDirectory.set(layout.buildDirectory.dir("test-events-listener/classes"))
}
val testEventsJar by tasks.registering(Jar::class) {
    archiveFileName.set("test-events-listener.jar")
    destinationDirectory.set(layout.buildDirectory.dir("test-events-listener"))
    from(compileTestEvents.flatMap { it.destinationDirectory })
    from("gradle/test-events/src/main/resources")
}
val signingKey = providers.environmentVariable("SIGNING_KEY").orNull
val signingPassphrase = providers.environmentVariable("SIGNING_PASSPHRASE").orNull
val centralBundleDir = providers.environmentVariable("MAVEN_CENTRAL_BUNDLE_DIR").orNull

subprojects {
    group = rootProject.group
    version = rootProject.version

    plugins.withId("org.jetbrains.kotlin.jvm") {
        apply(from = rootProject.file("gradle/kotlin-detekt.gradle"))
        val localBindingsBuild = gradle.includedBuilds.find { it.name == "zlink-bindings-java" }
        if (localBindingsBuild != null) {
            tasks.matching { it.name == "compileKotlin" || it.name == "compileTestKotlin" }.configureEach {
                dependsOn(localBindingsBuild.task(":jar"))
            }
        }
    }

    plugins.withType<JavaPlugin> {
        val localBindingsBuild = gradle.includedBuilds.find { it.name == "zlink-bindings-java" }
        if (localBindingsBuild != null) {
            tasks.withType<JavaCompile>().configureEach {
                dependsOn(localBindingsBuild.task(":jar"))
            }
        }

        extensions.configure<JavaPluginExtension> {
            withSourcesJar()
            withJavadocJar()
        }

        tasks.withType<Javadoc>().configureEach {
            (options as StandardJavadocDocletOptions).addStringOption("Xdoclint:-missing", "-quiet")
            // Kotlin-only modules (zlink-framework-kotlin, zlink-http-client-kotlin) have no
            // Java sources; javadoc then reports "No public or protected classes found" and
            // must not fail the publication. Maven Central only requires the -javadoc jar to exist.
            isFailOnError = false
        }

        extensions.configure<SourceSetContainer> {
            val main by getting
            val test by getting

            val contractTest by creating {
                java.srcDir("src/contractTest/java")
                resources.srcDir("src/contractTest/resources")
                compileClasspath += main.output + test.compileClasspath
                runtimeClasspath += output + compileClasspath + test.runtimeClasspath
            }

            val fakeBackendTest by creating {
                java.srcDir("src/fakeBackendTest/java")
                resources.srcDir("src/fakeBackendTest/resources")
                compileClasspath += main.output + test.compileClasspath
                runtimeClasspath += output + compileClasspath + test.runtimeClasspath
            }

            val integrationTest by creating {
                java.srcDir("src/integrationTest/java")
                resources.srcDir("src/integrationTest/resources")
                compileClasspath += main.output + test.compileClasspath
                runtimeClasspath += output + compileClasspath + test.runtimeClasspath
            }

            val sampleTest by creating {
                java.srcDir("src/sampleTest/java")
                resources.srcDir("src/sampleTest/resources")
                compileClasspath += main.output + test.compileClasspath
                runtimeClasspath += output + compileClasspath + test.runtimeClasspath
            }
        }

        configurations.named("contractTestImplementation") {
            extendsFrom(configurations.getByName("testImplementation"))
        }
        configurations.named("contractTestRuntimeOnly") {
            extendsFrom(configurations.getByName("testRuntimeOnly"))
        }
        configurations.named("fakeBackendTestImplementation") {
            extendsFrom(configurations.getByName("testImplementation"))
        }
        configurations.named("fakeBackendTestRuntimeOnly") {
            extendsFrom(configurations.getByName("testRuntimeOnly"))
        }
        configurations.named("integrationTestImplementation") {
            extendsFrom(configurations.getByName("testImplementation"))
        }
        configurations.named("integrationTestRuntimeOnly") {
            extendsFrom(configurations.getByName("testRuntimeOnly"))
        }
        configurations.named("sampleTestImplementation") {
            extendsFrom(configurations.getByName("testImplementation"))
        }
        configurations.named("sampleTestRuntimeOnly") {
            extendsFrom(configurations.getByName("testRuntimeOnly"))
        }

        dependencies {
            add("testImplementation", platform("org.junit:junit-bom:$junitVersion"))
            add("testImplementation", "org.junit.jupiter:junit-jupiter")
            add("testRuntimeOnly", "org.junit.platform:junit-platform-launcher")
            add("testRuntimeOnly", files(testEventsJar))
        }

        tasks.withType<Test>().configureEach {
            useJUnitPlatform()
            if (name == "test" && project.name in setOf("zlink-framework-core", "zlink-framework-kotlin")) {
                inputs.files(
                    rootProject.file("../../doc/contract-inventory/terminators.json"),
                    rootProject.file(
                        "../../doc/framework/common/spec/server/01-execution/01-submit-and-completion.ko.md",
                    ),
                )
            }
            // ZLinkTestRepeat reads this in the test JVM.
            inputs.property("testFull", providers.environmentVariable("ZLINK_TEST_FULL").orElse(""))
            if (coreTestShard != null && name == "test" && project.name == "zlink-framework-core") {
                val (index, count) = coreTestShard
                inputs.property("zlink.testShard", "$index/$count")
                // A nested class file (Outer$Inner.class) belongs to the shard of its outer class.
                exclude { file ->
                    !file.isDirectory && file.path.endsWith(".class") &&
                        Math.floorMod(
                            file.path.removeSuffix(".class").substringBefore('$').replace('/', '.').hashCode(),
                            count,
                        ) != index
                }
            }
            systemProperty("zlink.wire.dir", zlinkWireDir.path)
            jvmArgs("--enable-native-access=ALL-UNNAMED")
            val testEvents = layout.buildDirectory.file("test-events/$name.log").get().asFile
            val crashDirectory = layout.buildDirectory.dir("jvm-crashes/$name").get().asFile
            jvmArgs("-XX:ErrorFile=${crashDirectory.resolve("hs_err_pid%p.log").absolutePath}")
            systemProperty("zlink.test.events.file", testEvents.absolutePath)
            doFirst {
                testEvents.parentFile.mkdirs()
                testEvents.writeText("")
                crashDirectory.mkdirs()
            }
            // The core tests are most of the test time. On a CI machine with 4 cores two processes halved
            // it, and three were slower than two.
            if (name == "test" && project.name == "zlink-framework-core") {
                maxParallelForks = 2
            }
            if (singleWorker || name == "integrationTest") {
                maxParallelForks = 1
            }
            if (singleWorker) {
                systemProperty("junit.jupiter.execution.parallel.enabled", "false")
            }
            // CI logs must show the failure message (expected/actual), not only the
            // exception type: a rerun replaces the uploaded result XML.
            testLogging {
                events(org.gradle.api.tasks.testing.logging.TestLogEvent.FAILED)
                if (System.getenv("ZLINK_CI_TEST_PROGRESS") == "true") {
                    events(
                        org.gradle.api.tasks.testing.logging.TestLogEvent.STARTED,
                        org.gradle.api.tasks.testing.logging.TestLogEvent.PASSED,
                        org.gradle.api.tasks.testing.logging.TestLogEvent.SKIPPED,
                    )
                }
                exceptionFormat = org.gradle.api.tasks.testing.logging.TestExceptionFormat.FULL
            }
        }

        fun registerSourceSetTestTask(taskName: String, sourceSetName: String) {
            val sourceSets = extensions.getByType<SourceSetContainer>()
            val sourceSet = sourceSets.getByName(sourceSetName)
            tasks.register<Test>(taskName) {
                description = "Runs the $sourceSetName source set."
                group = LifecycleBasePlugin.VERIFICATION_GROUP
                testClassesDirs = sourceSet.output.classesDirs
                classpath = sourceSet.runtimeClasspath
                shouldRunAfter(tasks.named("test"))
                useJUnitPlatform()
            }
            tasks.named("check") {
                dependsOn(taskName)
            }
        }

        registerSourceSetTestTask("contractTest", "contractTest")
        registerSourceSetTestTask("fakeBackendTest", "fakeBackendTest")
        registerSourceSetTestTask("integrationTest", "integrationTest")
        registerSourceSetTestTask("sampleTest", "sampleTest")
    }

    plugins.withId("maven-publish") {
        pluginManager.apply("signing")
        extensions.configure<PublishingExtension> {
            publications {
                create<MavenPublication>("mavenJava") {
                    // Maven Central validation requires explicit dependency versions;
                    // Spring BOM-managed dependencies would otherwise be published
                    // without a version. Write the resolved versions into the POM.
                    versionMapping {
                        usage("java-api") { fromResolutionOf("runtimeClasspath") }
                        usage("java-runtime") { fromResolutionResult() }
                    }
                    from(components.findByName("shadow") ?: components["java"])
                    groupId = project.group.toString()
                    artifactId = project.name
                    version = project.version.toString()
                    pom {
                        name.set(project.name)
                        description.set(project.description ?: project.name)
                        url.set("https://github.com/zlinksystems/zlink")
                        licenses {
                            // Client-side packages ship under Apache-2.0.
                            if (project.name in setOf(
                                    "zlink-http-client",
                                    "zlink-http-client-kotlin",
                                    "zlink-stream-connector",
                                    "zlink-framework-json-internal")) {
                                license {
                                    name.set("Apache-2.0")
                                    url.set("https://www.apache.org/licenses/LICENSE-2.0")
                                }
                            } else {
                                license {
                                    name.set("Elastic License 2.0")
                                    url.set("https://www.elastic.co/licensing/elastic-license")
                                }
                            }
                        }
                        developers {
                            developer {
                                id.set("zlink-systems")
                                name.set("zlink")
                            }
                        }
                        scm {
                            connection.set("scm:git:https://github.com/zlinksystems/zlink.git")
                            developerConnection.set("scm:git:git@github.com:zlinksystems/zlink.git")
                            url.set("https://github.com/zlinksystems/zlink")
                        }
                    }
                }
            }
            repositories {
                if (!centralBundleDir.isNullOrBlank()) {
                    maven {
                        name = "centralStaging"
                        url = uri(centralBundleDir)
                    }
                }
                maven {
                    name = "releaseRepo"
                    val configuredUrl = providers.environmentVariable("MAVEN_REPOSITORY_URL")
                    val githubRepo = providers.environmentVariable("GITHUB_REPOSITORY")
                    val repoUrl = configuredUrl.orElse(
                        githubRepo.map { "https://maven.pkg.github.com/$it" }
                    ).orElse(layout.buildDirectory.dir("repo").map { it.asFile.toURI().toString() })
                    url = uri(repoUrl.get())
                    // file:// local repositories reject any authentication scheme; only
                    // remote repositories take credentials.
                    if (!repoUrl.get().startsWith("file:")) {
                        credentials {
                            val configuredUser = providers.environmentVariable("MAVEN_REPOSITORY_USERNAME")
                            val configuredPassword = providers.environmentVariable("MAVEN_REPOSITORY_PASSWORD")
                            val githubActor = providers.environmentVariable("GITHUB_ACTOR")
                            val githubToken = providers.environmentVariable("GITHUB_TOKEN")
                            username = configuredUser.orElse(githubActor).orNull
                            password = configuredPassword.orElse(githubToken).orNull
                        }
                    }
                }
            }
        }
        afterEvaluate {
            extensions.configure<SigningExtension> {
                isRequired = false
                if (!signingKey.isNullOrBlank() && !signingPassphrase.isNullOrBlank()) {
                    useInMemoryPgpKeys(
                        String(Base64.getDecoder().decode(signingKey)),
                        signingPassphrase,
                    )
                    sign(extensions.getByType<PublishingExtension>().publications)
                }
            }
        }
    }
}
