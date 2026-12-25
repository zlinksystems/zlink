plugins {
    id("org.jetbrains.kotlin.jvm")
}

fun sampleProject(name: String) = project("${sampleRootPath()}:$name")

fun sampleRootPath(): String {
    val serverIndex = path.indexOf(":Server")
    return if (serverIndex >= 0) path.substring(0, serverIndex) else path.substringBeforeLast(":", "")
}

dependencies {
    api(sampleProject("Shared"))
    api(zlinkLibs.zlink.framework.core)
    api(zlinkLibs.zlink.framework.locations.etcd)
    api("io.lettuce:lettuce-core:6.3.2.RELEASE")
    api("com.fasterxml.jackson.core:jackson-databind:2.17.2")
    api("com.fasterxml.jackson.module:jackson-module-kotlin:2.17.2")
    api("org.springframework.boot:spring-boot:3.5.14")
    implementation("org.slf4j:slf4j-api:2.0.16")
}
