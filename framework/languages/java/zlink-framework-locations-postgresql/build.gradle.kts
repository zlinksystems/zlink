plugins {
    `java-library`
    `maven-publish`
}

description = "ZLink Java PostgreSQL location and relocation store extension"

dependencies {
    api(project(":zlink-framework-provider-abstractions"))
    implementation("org.postgresql:postgresql:42.7.15")
}

sourceSets.test { java.srcDir(rootProject.file("zlink-framework-provider-abstractions/src/providerContractTest")) }

tasks.withType<Javadoc>().configureEach { exclude("**/internal/**") }

tasks.named<Test>("test") {
    inputs.property("postgresqlConfigured", System.getenv("ZLINK_POSTGRESQL_JDBC_URL")
        ?: System.getenv("ZLINK_POSTGRESQL_CONNECTION_STRING").orEmpty())
    inputs.property("postgresqlRequired", System.getenv("ZLINK_REQUIRE_PG").orEmpty())
    inputs.property("failoverEnabled", System.getenv("ZLINK_POSTGRESQL_FAILOVER_TEST") == "1")
}
