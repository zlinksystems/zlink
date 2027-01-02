plugins { application }

dependencies {
    implementation(project(":server:shared"))
    testImplementation(kotlin("test-junit"))
}

application {
    mainClass.set("MyGame.server.ProgramKt")
    applicationDefaultJvmArgs = listOf("--enable-native-access=ALL-UNNAMED")
}
