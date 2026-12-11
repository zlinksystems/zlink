plugins {
    `java-library`
    `maven-publish`
}

description = "ZLink Framework Java Spring Boot starter"

java {
    modularity.inferModulePath.set(true)
}

dependencies {
    implementation(project(":zlink-framework-binding-internal"))
    api(project(":zlink-framework-core"))
    api(project(":zlink-http-client"))
    api("org.springframework.boot:spring-boot-autoconfigure:3.5.14")
    api("org.springframework:spring-context")
    api("org.springframework.boot:spring-boot-actuator:3.5.14")
    compileOnlyApi("io.micrometer:micrometer-core:1.15.8")
    testImplementation("io.micrometer:micrometer-core:1.15.8")
    testImplementation(project(":zlink-stream-connector"))
    testRuntimeOnly("org.slf4j:slf4j-jdk14:2.0.16")
    testImplementation(project(":zlink-framework-testkit"))
    testImplementation(testFixtures(project(":zlink-framework-core")))
    testImplementation(project(":zlink-framework-codec-protobuf"))
    testImplementation("com.google.protobuf:protobuf-java:4.30.2")
    testImplementation(project(":zlink-framework-locations-redis"))
}

tasks.named<Test>("integrationTest") {
    val integrationTestRuntimeClasspath = sourceSets["integrationTest"].runtimeClasspath
    inputs.files(integrationTestRuntimeClasspath)
        .withPropertyName("integrationTestRuntimeClasspath")
    doFirst {
        systemProperty("zlink.test.classpath", integrationTestRuntimeClasspath.asPath)
    }
    inputs.property("redisEndpoint", System.getenv("ZLINK_REDIS_TEST_ENDPOINT") ?: "")
}

// Spring resolves Java parameter names from MethodParameters metadata.
tasks.named<JavaCompile>("compileTestJava") {
    options.compilerArgs.add("-parameters")
}

// Shared observability contract; the fixture remains outside language source trees.
tasks.named<ProcessResources>("processTestResources") {
    from(rootProject.file("../../runtime/protocol/fixtures/runtime-metrics-v1.json"))
}
