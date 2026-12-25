val frameworkRoot = generateSequence(settingsDir.parentFile) { it.parentFile }
    .firstOrNull { candidate ->
        candidate.resolve("settings.gradle.kts").isFile &&
            candidate.resolve("gradle/zlink-local-packages.settings.gradle.kts").isFile
    }

// The samples build and the perf build (framework/languages/java/perf, issue #1171) share this script; the perf
// build sits beside samples/, so the walk also looks for a samples/gradle folder.
val samplesGradleDir = generateSequence(settingsDir) { it.parentFile }
    .flatMap { sequenceOf(it.resolve("gradle"), it.resolve("samples/gradle")) }
    .first { it.resolve("zlink-sample-dependencies.settings.gradle.kts").isFile }
apply(from = samplesGradleDir.resolve("zlink-jvm-baseline.settings.gradle.kts"))

val packageMode = providers.gradleProperty("zlink.samples.packageMode")
    .map(String::toBoolean)
    .orElse(frameworkRoot == null)
    .get()
val frameworkVersionDefault = if (packageMode) {
    providers.provider { "0.36.0" }
} else {
    val localFrameworkRoot = checkNotNull(frameworkRoot) {
        "Developer mode requires the zlink Java framework source above the samples directory. " +
            "Use -Pzlink.samples.packageMode=true for published packages."
    }
    val versionFile = localFrameworkRoot.resolve("VERSION").canonicalFile
    val versionFileRelativeToSettings = settingsDir.toPath()
        .relativize(versionFile.toPath())
        .toString()
    providers.fileContents(layout.settingsDirectory.file(versionFileRelativeToSettings))
        .asText
        .map { contents ->
            requireNotNull(
                Regex("""ZLINK_FRAMEWORK_VERSION=([0-9]+\.[0-9]+\.[0-9]+)""")
                    .matchEntire(contents.trim())
            ) { "FRAMEWORK_VERSION must contain exactly ZLINK_FRAMEWORK_VERSION=X.Y.Z" }
                .groupValues[1]
        }
}
val frameworkVersion = providers.gradleProperty("zlink.frameworkVersion")
    .orElse(frameworkVersionDefault)
    .get()
gradle.extensions.extraProperties["zlink.samples.effectivePackageMode"] = packageMode
gradle.extensions.extraProperties["zlink.samples.frameworkVersion"] = frameworkVersion

if (packageMode && !providers.environmentVariable("ZLINK_JAVA_BINDINGS_SOURCE").orNull.isNullOrBlank()) {
    error("Package mode cannot use ZLINK_JAVA_BINDINGS_SOURCE.")
}

if (packageMode) {
    val bindingsVersion = providers.gradleProperty("zlink.bindingsVersion")
        .orElse("1.34.3")
        .get()
    dependencyResolutionManagement {
        versionCatalogs {
            create("zlinkLibs") {
                library("zlink-bindings", "systems.zlink", "zlink").version(bindingsVersion)
            }
        }
        repositoriesMode.set(RepositoriesMode.FAIL_ON_PROJECT_REPOS)
        repositories {
            // Packages that are not published yet, as in the tutorial and quickstart settings.
            providers.gradleProperty("zlink.localPackageRoot")
                .orElse(providers.environmentVariable("ZLINK_LOCAL_PACKAGE_ROOT"))
                .orNull
                ?.takeIf { it.isNotBlank() }
                ?.let { root -> maven { url = uri(file(root).resolve("maven")) } }
            mavenCentral()
        }
    }
} else {
    val localFrameworkRoot = checkNotNull(frameworkRoot) {
        "Developer mode requires the zlink Java framework source above the samples directory. " +
            "Use -Pzlink.samples.packageMode=true for published packages."
    }
    apply(from = localFrameworkRoot.resolve("gradle/zlink-local-packages.settings.gradle.kts"))
}

dependencyResolutionManagement {
    versionCatalogs.named("zlinkLibs") {
        version("zlink-framework", frameworkVersion)
        library("zlink-framework-core", "systems.zlink", "zlink-framework-core")
            .versionRef("zlink-framework")
        library("zlink-framework-codec-protobuf", "systems.zlink", "zlink-framework-codec-protobuf")
            .versionRef("zlink-framework")
        library("zlink-framework-locations-redis", "systems.zlink", "zlink-framework-locations-redis")
            .versionRef("zlink-framework")
        library("zlink-framework-spring-boot-starter", "systems.zlink", "zlink-framework-spring-boot-starter")
            .versionRef("zlink-framework")
        library("zlink-framework-kotlin", "systems.zlink", "zlink-framework-kotlin")
            .versionRef("zlink-framework")
        library("zlink-http-client-java", "systems.zlink", "zlink-http-client")
            .versionRef("zlink-framework")
        library("zlink-http-client-kotlin", "systems.zlink", "zlink-http-client-kotlin")
            .versionRef("zlink-framework")
        library("zlink-stream-connector", "systems.zlink", "zlink-stream-connector")
            .versionRef("zlink-framework")
    }
}

if (!packageMode) {
    includeBuild(checkNotNull(frameworkRoot)) {
        name = "zlink-framework-java-build"
    }
}
