plugins {
    `java-library`
}

dependencies {
    api(zlinkLibs.zlink.framework.core)
    api(zlinkLibs.zlink.framework.locations.etcd)
    api("io.micrometer:micrometer-core:1.15.8")
    api("org.springframework.boot:spring-boot:3.5.14")
    implementation("org.slf4j:slf4j-api:2.0.16")
}
