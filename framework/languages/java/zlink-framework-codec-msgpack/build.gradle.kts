plugins {
    `java-library`
    `maven-publish`
}

description = "ZLink Java framework MessagePack codec extension"

dependencies {
    api(project(":zlink-framework-core"))
    api(project(":zlink-stream-connector"))
    implementation("com.fasterxml.jackson.core:jackson-databind:2.17.2")
    // 0.9.9+ calls Jackson APIs absent from the framework's pinned 2.17.2 runtime.
    implementation("org.msgpack:jackson-dataformat-msgpack:0.9.8")
    testImplementation("com.google.protobuf:protobuf-java:4.30.2")
}
