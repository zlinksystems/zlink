import com.google.protobuf.gradle.id

plugins {
    `java-library`
    id("com.google.protobuf") version "0.9.4"
}

dependencies {
    // spec section 3: gRPC and the ZLink framework carry the same protobuf DTO, and the
    // raw row puts the same encoded BenchPayload on the wire (FB-024).
    api("com.google.protobuf:protobuf-java:4.30.2")
    api("com.fasterxml.jackson.core:jackson-databind:2.17.2")
    implementation("systems.zlink:zlink-framework-json-internal:0.10.0")
    compileOnly("systems.zlink:zlink-framework-core:0.10.0")
    api("io.grpc:grpc-protobuf:1.72.0")
    api("io.grpc:grpc-stub:1.72.0")
    compileOnly("org.apache.tomcat:annotations-api:6.0.53")
    api(zlinkLibs.zlink.bindings)
    testImplementation("org.junit.jupiter:junit-jupiter:5.12.2")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher:1.12.2")
}

tasks.withType<Test>().configureEach {
    enabled = true
    useJUnitPlatform()
}

sourceSets {
    main {
        proto {
            srcDir("../../proto")
        }
    }
}

protobuf {
    protoc { artifact = "com.google.protobuf:protoc:4.30.2" }
    plugins { id("grpc") { artifact = "io.grpc:protoc-gen-grpc-java:1.72.0" } }
    generateProtoTasks {
        all().forEach { it.plugins { id("grpc") } }
    }
}

val rawWireTest by tasks.registering(JavaExec::class) {
    description = "Compare raw BenchPayload wire bytes with protobuf and the fixed pre-change dump"
    classpath = sourceSets.test.get().runtimeClasspath
    mainClass.set("systems.zlink.bench.withgrpc.shared.RawWireTest")
    jvmArgs("--enable-native-access=ALL-UNNAMED")
    dependsOn(tasks.testClasses)
}
tasks.check { dependsOn(rawWireTest) }

val triggerCompletionTest by tasks.registering(JavaExec::class) {
    classpath = sourceSets.test.get().runtimeClasspath
    mainClass.set("systems.zlink.bench.withgrpc.shared.TriggerCompletionTest")
    dependsOn(tasks.testClasses)
}
tasks.check { dependsOn(triggerCompletionTest) }
