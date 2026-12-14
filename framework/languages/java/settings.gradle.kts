pluginManagement {
    resolutionStrategy {
        eachPlugin {
            if (requested.id.id == "com.google.protobuf") {
                useModule("com.google.protobuf:protobuf-gradle-plugin:${requested.version}")
            }
        }
    }
    repositories {
        mavenCentral()
        gradlePluginPortal()
    }
}

apply(from = generateSequence(settingsDir) { it.parentFile }
    .first { it.resolve("gradle/zlink-local-packages.settings.gradle.kts").isFile }
    .resolve("gradle/zlink-local-packages.settings.gradle.kts"))

rootProject.name = "zlink-framework-java"

val includeSamples = providers.gradleProperty("zlink.includeSamples")
    .map { !it.equals("false", ignoreCase = true) }
    .orElse(true)
    .get()

if (gradle.parent == null && includeSamples) {
    includeBuild("samples") {
        name = "zlink-framework-java-samples"
    }
}

include(
    "zlink-framework-provider-abstractions",
    "zlink-framework-binding-internal",
    "zlink-framework-json-internal",
    "zlink-framework-core",
    "zlink-framework-codec-protobuf",
    "zlink-framework-codec-msgpack",
    "zlink-framework-locations-redis",
    "zlink-framework-locations-etcd",
    "zlink-framework-locations-postgresql",
    "zlink-http-client",
    "zlink-framework-spring-boot-starter",
    "zlink-stream-connector",
    "zlink-framework-kotlin",
    "zlink-http-client-kotlin",
    "zlink-framework-testkit",
    //  가이드 교육용 예제. 배포 대상이 아니고 컴파일만 한다.
    "zlink-framework-doc-examples",
)
