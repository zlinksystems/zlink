plugins { application }

val framework = providers.gradleProperty("frameworkVersion").getOrElse("0.36.1")
val binding = providers.gradleProperty("zlinkVersion").getOrElse("1.34.1")

java { toolchain { languageVersion.set(JavaLanguageVersion.of(25)) } }

dependencies {
    implementation("systems.zlink:zlink-framework-core:$framework")
    implementation("systems.zlink:zlink-framework-spring-boot-starter:$framework")
    implementation("systems.zlink:zlink") { version { strictly(binding) } }
    implementation("org.springframework.boot:spring-boot-starter:3.5.14")
}

application {
    mainClass.set("check.Answers")
    applicationDefaultJvmArgs = listOf("--enable-native-access=ALL-UNNAMED")
}

// One classpath entry: the jar list is longer than a cmd.exe line on some paths.
tasks.withType<CreateStartScripts>().configureEach {
    doLast {
        unixScript.writeText(unixScript.readText().replace(Regex("(?m)^CLASSPATH=.*$"), "CLASSPATH=\\\$APP_HOME/lib/*"))
        windowsScript.writeText(windowsScript.readText().replace(Regex("(?m)^set CLASSPATH=.*$"), "set CLASSPATH=%APP_HOME%\\\\lib\\\\*"))
    }
}
