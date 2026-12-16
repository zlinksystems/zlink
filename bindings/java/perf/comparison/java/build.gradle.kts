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
    java.srcDir("../../common/src/main/java")
    java.srcDir("../shared/src/main/java")
    resources.srcDir("../../multi/Zlink.BindingBench.Multi/src/main/resources")
}

application {
    applicationName = "zlink-binding-comparison-java"
    mainClass.set("systems.zlink.perf.comparison.JavaComparison")
    applicationDefaultJvmArgs = listOf("--enable-native-access=ALL-UNNAMED")
}
