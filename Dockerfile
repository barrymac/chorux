# syntax=docker/dockerfile:1
# chorux — coordination messaging service
# Build:  docker build -t chorux .
# The service exposes MCP (streamable HTTP) on :8080.

FROM eclipse-temurin:21-jdk AS build
WORKDIR /workspace

# Layer 1: warm Gradle wrapper + Kotlin/Spring Boot/runtime dependencies before copying src
COPY gradlew gradlew
COPY gradle gradle
COPY build.gradle.kts settings.gradle.kts gradle.properties* ./
RUN mkdir -p src/main/kotlin \
 && ./gradlew --no-daemon dependencies compileKotlin -q >/dev/null 2>&1 || true \
 && rm -rf src

# Layer 2: real sources + optional build metadata (only compiles chorux sources)
ARG GIT_SHA
ENV GIT_SHA=${GIT_SHA}
COPY src src
RUN ./gradlew --no-daemon bootJar -x test -q

FROM eclipse-temurin:21-jre
WORKDIR /app
RUN useradd -r -u 10001 chorux
COPY --from=build /workspace/build/libs/*.jar /app/chorux.jar
USER chorux
EXPOSE 8080
ENTRYPOINT ["java", "-jar", "/app/chorux.jar"]
