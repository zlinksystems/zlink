plugins {
    `java-library`
    id("org.jetbrains.kotlin.jvm")
}

dependencies {
    api(project("${path.substringBefore(":Server")}:Shared"))
    api(zlinkLibs.zlink.framework.core)
    api(zlinkLibs.zlink.framework.locations.etcd)
    implementation("org.slf4j:slf4j-api:2.0.16")
}
