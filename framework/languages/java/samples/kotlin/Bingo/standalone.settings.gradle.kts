pluginManagement {
    // The plugin marker is only on the Gradle Plugin Portal; resolve the module from Central.
    val protobufPluginVersion = "0.9.4"
    resolutionStrategy {
        eachPlugin {
            if (requested.id.id == "com.google.protobuf") {
                useModule("com.google.protobuf:protobuf-gradle-plugin:$protobufPluginVersion")
            }
        }
    }
    plugins {
        id("com.google.protobuf") version protobufPluginVersion
    }
    repositories {
        mavenCentral()
        gradlePluginPortal()
    }
}

apply(from = settingsDir.resolve("../../gradle/zlink-sample-dependencies.settings.gradle.kts"))

rootProject.name = "zlink-kotlin-sample-bingo"

include("Client")
include("Server:Api")
include("Server:Configuration")
include("Server:Matchmaking")
include("Server:Play")
include("Server:Session")
include("Shared")
