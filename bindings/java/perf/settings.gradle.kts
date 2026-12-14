rootProject.name = "zlink-java-perf"

includeBuild("..") {
    name = "zlink-java"
}

include(":perf-single")
include(":perf-multi")
include(":comparison-java")

project(":perf-single").projectDir = file("single/Zlink.BindingBench")
project(":perf-multi").projectDir = file("multi/Zlink.BindingBench.Multi")
project(":comparison-java").projectDir = file("comparison/java")

dependencyResolutionManagement {
    versionCatalogs {
        create("libs") {
            from(files("../gradle/libs.versions.toml"))
        }
    }
}
