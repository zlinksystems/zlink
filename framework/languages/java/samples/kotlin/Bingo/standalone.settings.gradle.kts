pluginManagement {
    resolutionStrategy {
        eachPlugin {
            if (requested.id.id == "com.google.protobuf") {
                useModule("com.google.protobuf:protobuf-gradle-plugin:${requested.version}")
            }
        }
    }
    plugins {
        id("com.google.protobuf") version "0.9.4"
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
