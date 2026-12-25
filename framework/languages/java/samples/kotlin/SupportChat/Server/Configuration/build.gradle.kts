plugins {
    id("org.jetbrains.kotlin.jvm")
}

dependencies {
    implementation(project("${path.substringBefore(":Server")}:Shared"))
    implementation(zlinkLibs.zlink.framework.core)
    implementation(zlinkLibs.zlink.framework.locations.etcd)
    implementation("org.springframework.boot:spring-boot:3.5.14")
    implementation("org.slf4j:slf4j-api:2.0.16")
}
