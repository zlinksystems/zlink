import java.io.File

plugins {
    `java-library`
    `java-test-fixtures`
    `maven-publish`
    id("com.google.protobuf") version "0.9.4"
}

protobuf {
    protoc {
        artifact = "com.google.protobuf:protoc:4.30.2"
    }
}

// Test fixtures are shared by this repository's test source sets only, not published.
val javaComponent = components["java"] as AdhocComponentWithVariants
javaComponent.withVariantsFromConfiguration(configurations["testFixturesApiElements"]) { skip() }
javaComponent.withVariantsFromConfiguration(configurations["testFixturesRuntimeElements"]) { skip() }

description = "ZLink Framework Java core contracts, runtime, handler scanner, and backend adapter"

java {
    modularity.inferModulePath.set(true)
}

tasks.withType<JavaCompile>().configureEach {
    // Qualified exports name companion modules that intentionally depend on
    // this artifact, so they are absent while the core module itself compiles.
    options.compilerArgs.add("-Xlint:-module")
}

// The standalone UDP issuer ships inside this JAR (native/<platform>/) so connect token
// verification works without ZLINK_UDP_NATIVE_DIR. Release builds pass the built libraries with
// -Pzlink.udpIssuerLinuxX64Dir / -Pzlink.udpIssuerWinX64Dir and -Pzlink.requireUdpIssuer=true;
// local and test builds without the properties simply skip the resources.
val udpIssuerLinuxX64Dir = providers.gradleProperty("zlink.udpIssuerLinuxX64Dir")
val udpIssuerWinX64Dir = providers.gradleProperty("zlink.udpIssuerWinX64Dir")
val requireUdpIssuer = providers.gradleProperty("zlink.requireUdpIssuer").map { it == "true" }.orElse(false)
val prepareUdpIssuerResources by tasks.registering(Sync::class) {
    description = "Stages the standalone UDP issuer libraries as JAR resources."
    into(layout.buildDirectory.dir("generated/udp-issuer-resources"))
    val platforms = listOf(
        Triple("linux-x64", "libzlink_udp_issuer.so", udpIssuerLinuxX64Dir),
        Triple("win-x64", "zlink_udp_issuer.dll", udpIssuerWinX64Dir),
    )
    if (udpIssuerLinuxX64Dir.isPresent || udpIssuerWinX64Dir.isPresent) {
        from("../../../../core/connect-token/NOTICE") {
            into("META-INF")
            rename { "zlink_udp_issuer.NOTICE" }
        }
    }
    val required = requireUdpIssuer
    inputs.property("requireUdpIssuer", required)
    doFirst {
        if (required.get()) {
            platforms.forEach { (platform, file, dir) ->
                val source = dir.orNull?.let { File(it, file) }
                check(source != null && source.isFile) {
                    "zlink.requireUdpIssuer=true needs $file for $platform; set " +
                        "-Pzlink.udpIssuerLinuxX64Dir / -Pzlink.udpIssuerWinX64Dir to the build output"
                }
            }
        }
    }
    platforms.forEach { (platform, file, dir) ->
        from(dir.map { File(it) }.orElse(layout.buildDirectory.dir("udp-issuer-unset").map { it.asFile })) {
            include(file)
            into("native/$platform")
        }
    }
}

val zlinkWireDir = rootProject.extra["zlinkWireDir"] as File

sourceSets {
    val main by getting {
        java.srcDir(File(zlinkWireDir, "generated/validators/java"))
        resources.srcDir(prepareUdpIssuerResources)
        proto {
            srcDir(File(zlinkWireDir, "schema"))
            include("channel-header-v1.proto", "service-wire-v1.proto")
        }
    }
    test {
        java.srcDir(rootProject.file("zlink-framework-provider-abstractions/src/providerContractTest"))
        resources.srcDir(File(zlinkWireDir, "golden"))
    }

    named("integrationTest") {
        compileClasspath += sourceSets.test.get().output
    }
}

tasks.named<Test>("test") {
    // Tests compile against the unshaded protobuf API. The self dependency
    // through test fixtures also contributes the published shadow artifact.
    classpath = sourceSets.main.get().output + classpath
}

val verifyPublicContractModuleBoundary by tasks.registering {
    description =
        "Verifies that JPMS exports application contracts but hides runtime internals."
    group = LifecycleBasePlugin.VERIFICATION_GROUP
    val starterJar = project(":zlink-framework-spring-boot-starter")
        .tasks.named<Jar>("jar")
    val testkitJar = project(":zlink-framework-testkit")
        .tasks.named<Jar>("jar")
    dependsOn(tasks.jar, starterJar, testkitJar)
    val javaToolchains = project.extensions.getByType<JavaToolchainService>()
    val configuredToolchain = project.extensions.getByType<JavaPluginExtension>().toolchain
    val compiler = javaToolchains.compilerFor(configuredToolchain)
    val launcher = javaToolchains.launcherFor(configuredToolchain)

    doLast {
        val javacExecutable = compiler.get().executablePath.asFile.absolutePath
        val companionProjects = listOf(
            project(":zlink-framework-spring-boot-starter"),
            project(":zlink-framework-testkit"),
        )
        val modulePath = buildList {
            add(tasks.jar.get().archiveFile.get().asFile)
            add(starterJar.get().archiveFile.get().asFile)
            add(testkitJar.get().archiveFile.get().asFile)
            (listOf(project) + companionProjects).forEach { moduleProject ->
                addAll(moduleProject.configurations.getByName("compileClasspath").files)
                addAll(moduleProject.configurations.getByName("runtimeClasspath").files)
            }
        }.filter { it.isFile && it.extension == "jar" }
            .distinctBy { it.absolutePath }
            .joinToString(File.pathSeparator) { it.absolutePath }

        fun compileFixture(name: String): Int {
            val sourceRoot = layout.projectDirectory
                .dir("src/moduleBoundaryTest/$name").asFile
            val sources = sourceRoot.walkTopDown()
                .filter { it.isFile && it.extension == "java" }
                .map { it.absolutePath }
                .toList()
            val output = layout.buildDirectory
                .dir("module-boundary/$name").get().asFile
            output.deleteRecursively()
            output.mkdirs()
            return ProcessBuilder(
                javacExecutable,
                "--module-path",
                modulePath,
                "-d",
                output.absolutePath,
                *sources.toTypedArray(),
            ).inheritIO().start().waitFor()
        }

        check(compileFixture("positive") == 0) {
            "application contract package must remain exported"
        }
        check(compileFixture("negative") != 0) {
            "runtime/internal binding package must not be externally accessible"
        }
        check(compileFixture("directStartNegative") != 0) {
            "applications must not start ZLinkFrameworkRuntime directly"
        }
        check(compileFixture("companionInternalNegative") != 0) {
            "companion implementation packages must not be exported"
        }

        fun compileClasspathFixture(name: String): Int {
            val sourceRoot = layout.projectDirectory
                .dir("src/classpathBoundaryTest/$name").asFile
            val sources = sourceRoot.walkTopDown()
                .filter { it.isFile && it.extension == "java" }
                .map { it.absolutePath }
                .toList()
            val output = layout.buildDirectory
                .dir("classpath-boundary/$name").get().asFile
            output.deleteRecursively()
            output.mkdirs()
            val publicClasspath = buildList {
                add(tasks.jar.get().archiveFile.get().asFile.absolutePath)
                addAll(configurations.compileClasspath.get().files
                    .filterNot { it.name.startsWith("zlink-framework-binding-internal") }
                    .map { it.absolutePath })
            }.distinct().joinToString(File.pathSeparator)
            return ProcessBuilder(
                javacExecutable,
                "-classpath",
                publicClasspath,
                "-d",
                output.absolutePath,
                *sources.toTypedArray(),
            ).inheritIO().start().waitFor()
        }

        check(compileClasspathFixture("positive") == 0) {
            "application contract must compile on the public classpath"
        }
        check(compileClasspathFixture("negative") != 0) {
            "raw binding declarations must be absent from the public classpath"
        }
        check(compileClasspathFixture("directStartNegative") != 0) {
            "classpath applications must not start ZLinkFrameworkRuntime directly"
        }

        val javaExecutable = launcher.get().executablePath.asFile.absolutePath
        val validation = ProcessBuilder(
            javaExecutable,
            "--validate-modules",
            "--module-path",
            modulePath,
        ).inheritIO().start()
        check(validation.waitFor() == 0) {
            "core, Spring starter, and testkit must resolve on one module path"
        }

        val smokeSourceRoot = layout.projectDirectory
            .dir("src/moduleStartupTest/spring").asFile
        val smokeSources = smokeSourceRoot.walkTopDown()
            .filter { it.isFile && it.extension == "java" }
            .map { it.absolutePath }
            .toList()
        val smokeOutput = layout.buildDirectory
            .dir("module-startup/spring").get().asFile
        smokeOutput.deleteRecursively()
        smokeOutput.mkdirs()
        check(ProcessBuilder(
            javacExecutable,
            "--module-path",
            modulePath,
            "--patch-module",
            "zlink.framework.spring.boot.starter=${smokeSourceRoot.absolutePath}",
            "-d",
            smokeOutput.absolutePath,
            *smokeSources.toTypedArray(),
        ).inheritIO().start().waitFor() == 0) {
            "modular Spring bootstrap smoke must compile"
        }
        val smoke = ProcessBuilder(
            javaExecutable,
            "--module-path",
            modulePath,
            "--patch-module",
            "zlink.framework.spring.boot.starter=${smokeOutput.absolutePath}",
            "-m",
            "zlink.framework.spring.boot.starter/"
                + "systems.zlink.framework.spring.internal.runtime."
                + "ZLinkFrameworkBootstrapSmoke",
        ).inheritIO().start()
        check(smoke.waitFor() == 0) {
            "modular Spring bootstrap smoke must start the runtime"
        }
    }
}

tasks.named("test") {
    dependsOn(verifyPublicContractModuleBoundary)
}

dependencies {
    testImplementation(project(":zlink-framework-testkit"))
    testImplementation(project(":zlink-http-client"))
    testImplementation(project(":zlink-stream-connector"))
    testImplementation(project(":zlink-framework-spring-boot-starter"))
    testRuntimeOnly("io.micrometer:micrometer-core:1.15.8")
    testImplementation(project(":zlink-framework-codec-msgpack"))
    testImplementation(project(":zlink-framework-codec-protobuf"))
    testImplementation(project(":zlink-framework-locations-redis"))
    testImplementation(project(":zlink-framework-locations-etcd"))
    testImplementation(project(":zlink-framework-locations-postgresql"))
    testFixturesImplementation("io.lettuce:lettuce-core:7.6.0.RELEASE")
    testFixturesImplementation("org.junit.jupiter:junit-jupiter-api:5.10.2")
    add("integrationTestImplementation", project(":zlink-framework-locations-redis"))
    add("integrationTestImplementation", project(":zlink-stream-connector"))
    api(project(":zlink-framework-json-internal"))
    implementation(project(":zlink-framework-binding-internal"))
    api(project(":zlink-framework-provider-abstractions"))
    api(zlinkLibs.zlink.bindings)
    api("io.netty:netty-buffer:4.1.100.Final")
    api("com.fasterxml.jackson.core:jackson-databind:2.17.2")
    implementation("org.lz4:lz4-java:1.8.0")
    implementation("org.slf4j:slf4j-api:2.0.16")
    api("com.google.protobuf:protobuf-java:4.30.2")
}

// Shared observability contract; the fixture remains outside language source trees.
tasks.named<ProcessResources>("processTestResources") {
    from(rootProject.file("../../runtime/protocol/fixtures/runtime-metrics-v1.json"))
}

tasks.named<Test>("integrationTest") {
    inputs.property("redisEndpoint", System.getenv("ZLINK_REDIS_TEST_ENDPOINT") ?: "")
    val matrixMode = providers.environmentVariable("ZLINK_INVENTORY_MATRIX_MODE")
    inputs.property("inventoryMatrixMode", matrixMode.orElse(""))
    if (matrixMode.isPresent) {
        include("**/ZLinkRedisAggregateInventoryMatrixTest.class")
    }
    // Redis is external state and can differ even for the same matrix namespace.
    outputs.upToDateWhen { !matrixMode.isPresent }
    outputs.doNotCacheIf("Inventory matrix reads and writes external Redis") { matrixMode.isPresent }
}

// Use evaluated publications so conditional and convention-applied publishers are counted.
gradle.projectsEvaluated {
    val published = rootProject.subprojects.flatMap { module ->
        module.extensions.findByType<PublishingExtension>()?.publications
            ?.withType<MavenPublication>()?.map { it.artifactId }.orEmpty()
    }.sorted().joinToString(",")
    tasks.named<Test>("test") {
        systemProperty("zlink.framework.publishedPackages", published)
    }
}
