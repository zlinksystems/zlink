plugins {
    application
}

repositories { mavenCentral() }

java {
    toolchain { languageVersion.set(JavaLanguageVersion.of(libs.versions.java.get().toInt())) }
}

dependencies {
    implementation(project(":"))
    implementation(libs.netty.buffer)
    implementation("com.fasterxml.jackson.core:jackson-databind:2.17.2")
}

sourceSets.named("main") {
    java.srcDir("../shared/src/main/java")
}

application {
    applicationName = "zlink-binding-comparison-java"
    mainClass.set("systems.zlink.perf.comparison.JavaComparison")
    applicationDefaultJvmArgs = listOf("--enable-native-access=ALL-UNNAMED")
}

val testComparisonTarget by tasks.registering(Exec::class) {
    dependsOn(tasks.installDist)
    onlyIf { System.getProperty("os.name") == "Linux" }
    commandLine(
        "python3", rootProject.file("../../perf/comparison/test_target.py"),
        layout.buildDirectory.file("install/zlink-binding-comparison-java/bin/zlink-binding-comparison-java").get().asFile,
    )
}

tasks.check { dependsOn(testComparisonTarget) }
