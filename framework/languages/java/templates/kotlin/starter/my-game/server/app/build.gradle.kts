plugins { application }

dependencies { implementation(project(":server:shared")) }

application {
    mainClass.set("MyGame.server.ProgramKt")
    applicationDefaultJvmArgs = listOf("--enable-native-access=ALL-UNNAMED")
}
