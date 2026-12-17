plugins {
    kotlin("jvm") version "2.5.0"
    application
}

repositories { mavenCentral() }

val ktor = "3.6.2"
dependencies {
    implementation("io.ktor:ktor-server-core-jvm:$ktor")
    implementation("io.ktor:ktor-server-netty-jvm:$ktor")
    implementation("com.hazelcast:hazelcast:5.7.0")
    implementation("org.apache.kafka:kafka-clients:4.4.0")
    implementation("com.zaxxer:HikariCP:7.1.0")
    implementation("org.postgresql:postgresql:42.7.15")
    implementation("ch.qos.logback:logback-classic:1.6.8")
    implementation("com.fasterxml.jackson.module:jackson-module-kotlin:2.23.1")
    implementation("org.jetbrains.kotlinx:kotlinx-coroutines-core:1.11.0")
    testImplementation(kotlin("test"))
}

tasks.test { useJUnitPlatform(); testLogging { events("passed", "failed"); showStandardStreams = false } }

application { mainClass.set("sba.CommonKt") }
