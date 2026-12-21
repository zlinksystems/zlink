plugins {
    java
}

val generatedNativeResourcesDir = layout.buildDirectory.dir(
    "generated/zlink-native-resources/main",
)
val prepareZlinkErrnoResources by tasks.registering(Copy::class) {
    into(layout.buildDirectory.dir("generated/zlink-errno-resources"))
    from("../../common/errno") {
        include("*.properties")
        into("systems/zlink/internal/errno")
    }
}

repositories {
    mavenCentral()
}

java {
    toolchain {
        languageVersion = JavaLanguageVersion.of(libs.versions.java.get().toInt())
    }
}

sourceSets {
    named("main") {
        java.setSrcDirs(listOf("../src/main/java"))
        resources.setSrcDirs(listOf("../src/main/resources"))
        resources.srcDir(generatedNativeResourcesDir)
        resources.srcDir(prepareZlinkErrnoResources)
    }
}

dependencies {
    compileOnly(libs.netty.buffer)
    runtimeOnly(libs.netty.buffer)
}

tasks.named<ProcessResources>("processResources") {
    duplicatesStrategy = DuplicatesStrategy.EXCLUDE
}
