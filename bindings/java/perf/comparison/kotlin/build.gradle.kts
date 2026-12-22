plugins {
    application
    id("org.jetbrains.kotlin.jvm") version "2.3.21"
}

repositories { mavenCentral() }

java { toolchain { languageVersion.set(JavaLanguageVersion.of(libs.versions.java.get().toInt())) } }

dependencies {
    implementation(project(":"))
    implementation(libs.netty.buffer)
    implementation("org.jetbrains.kotlinx:kotlinx-coroutines-core:1.9.0")
    implementation("org.jetbrains.kotlinx:kotlinx-coroutines-jdk8:1.9.0")
    implementation("com.fasterxml.jackson.core:jackson-databind:2.17.2")
}

sourceSets.named("main") { java.srcDir("../shared/src/main/java") }

sourceSets.named("test") { java.srcDir("../shared/src/test/java") }

dependencies {
    testImplementation("org.junit.jupiter:junit-jupiter:5.11.4")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher:1.11.4")
}

tasks.test { useJUnitPlatform() }

application {
    applicationName = "zlink-binding-comparison-kotlin"
    mainClass.set("systems.zlink.perf.comparison.KotlinComparisonKt")
    applicationDefaultJvmArgs = listOf("--enable-native-access=ALL-UNNAMED")
}

val testComparisonTarget by tasks.registering(Exec::class) {
    dependsOn(tasks.installDist)
    onlyIf { System.getProperty("os.name") == "Linux" }
    commandLine(
        "python3", rootProject.file("../../perf/comparison/test_target.py"),
        layout.buildDirectory.file("install/zlink-binding-comparison-kotlin/bin/zlink-binding-comparison-kotlin").get().asFile,
        "--language", "kotlin",
    )
}

tasks.check { dependsOn(testComparisonTarget) }
