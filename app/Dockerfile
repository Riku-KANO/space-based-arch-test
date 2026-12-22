# syntax=docker/dockerfile:1
FROM gradle:9.9.4-jdk21 AS build
WORKDIR /src
COPY build.gradle.kts settings.gradle.kts gradle.properties ./
COPY src/main src/main
RUN --mount=type=cache,target=/home/gradle/.gradle/caches \
    gradle --no-daemon -Pkotlin.compiler.execution.strategy=in-process installDist

FROM eclipse-temurin:21-jre
COPY --from=build /src/build/install/sba-ticket /app
# The start script ends with `exec java`, so the JVM gets SIGTERM and can shut down in order.
CMD ["/app/bin/sba-ticket"]
