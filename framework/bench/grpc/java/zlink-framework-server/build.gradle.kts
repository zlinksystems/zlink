plugins { application }

dependencies {
    implementation(project(":shared"))
    // Server Protobuf is built into zlink-framework-core and selected by generated message type.
    implementation("systems.zlink:zlink-framework-core:0.10.0")
    implementation("systems.zlink:zlink-framework-spring-boot-starter:0.10.0")
    implementation("org.springframework.boot:spring-boot-starter:3.5.14")
    implementation(zlinkLibs.zlink.bindings)
}

application {
    applicationName = "bench-zlink-framework-server"
    mainClass.set("systems.zlink.bench.withgrpc.frameworkserver.ZLinkFrameworkBenchServer")
    applicationDefaultJvmArgs = listOf("--enable-native-access=ALL-UNNAMED")
}
