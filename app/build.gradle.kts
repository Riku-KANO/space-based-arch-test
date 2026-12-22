plugins {
    kotlin("jvm") version "2.5.0"
    application
}

repositories { mavenCentral() }

kotlin { jvmToolchain(21) }

val ktor = "3.6.2"
val coroutines = "1.11.0"
dependencies {
    implementation("io.ktor:ktor-server-core-jvm:$ktor")
    implementation("io.ktor:ktor-server-netty-jvm:$ktor")
    implementation("com.hazelcast:hazelcast:5.7.0")
    implementation("org.apache.kafka:kafka-clients:4.4.0")
    implementation("com.zaxxer:HikariCP:7.1.0")
    implementation("org.postgresql:postgresql:42.7.15")
    implementation("ch.qos.logback:logback-classic:1.6.8")
    implementation("com.fasterxml.jackson.module:jackson-module-kotlin:2.23.1")
    implementation("org.jetbrains.kotlinx:kotlinx-coroutines-core:$coroutines")
    testImplementation(kotlin("test"))
    testImplementation("io.ktor:ktor-server-test-host-jvm:$ktor")
}

tasks.test {
    useJUnitPlatform()
    maxParallelForks = 4   // test classes start their own Hazelcast clusters, each with its own name
    testLogging { events("passed", "failed"); showStandardStreams = false }
}

application { mainClass.set("sba.MainKt") }
