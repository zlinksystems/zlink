plugins {
    application
    id("org.jetbrains.kotlin.jvm") version "2.3.21"
}

repositories { mavenCentral() }

java { toolchain { languageVersion.set(JavaLanguageVersion.of(libs.versions.java.get().toInt())) } }

dependencies {
    implementation(project(":"))
    implementation(project(":perf-multi"))
    implementation("org.jetbrains.kotlinx:kotlinx-coroutines-core:1.9.0")
    implementation("org.jetbrains.kotlinx:kotlinx-coroutines-jdk8:1.9.0")
    implementation("com.fasterxml.jackson.core:jackson-databind:2.17.2")
    implementation("com.fasterxml.jackson.module:jackson-module-kotlin:2.17.2")
}

sourceSets.named("main") { java.srcDir("../shared/src/main/java") }

application {
    applicationName = "zlink-binding-comparison-kotlin"
    mainClass.set("systems.zlink.perf.comparison.KotlinComparisonKt")
    applicationDefaultJvmArgs = listOf("--enable-native-access=ALL-UNNAMED")
}
