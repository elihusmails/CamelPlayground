# syntax=docker/dockerfile:1

# ---- Stage 1: build the jar with the Maven Wrapper -------------------------
# A plain JDK image: ./mvnw downloads the Maven version pinned in
# .mvn/wrapper/maven-wrapper.properties, the same one used locally and in CI.
FROM eclipse-temurin:25-jdk AS build
WORKDIR /workspace

# Download dependencies into their own layer, so editing code doesn't
# re-download them. This is a normal layer (not a RUN --mount=type=cache)
# on purpose: CI's layer cache saves layers but not cache mounts, so with a
# mount a cached go-offline layer left ~/.m2 empty for the next step.
COPY .mvn ./.mvn
COPY mvnw pom.xml ./
RUN chmod +x mvnw && ./mvnw -B -q dependency:go-offline

COPY src ./src
# Tests run in CI's `./mvnw verify` step, not in the image build
RUN ./mvnw -B -q package -DskipTests

# Split the fat jar into layers (dependencies rarely change, our classes often),
# so rebuilt images reuse the big dependency layer.
RUN java -Djarmode=tools -jar target/camel-playground-*.jar \
        extract --layers --launcher --destination extracted

# ---- Stage 2: small runtime image with just a JRE --------------------------
FROM eclipse-temurin:25-jre-alpine
WORKDIR /app

# Pick up Alpine security fixes released since the base image was built
# (CI's Trivy scan fails the build on fixable HIGH/CRITICAL CVEs)
RUN apk upgrade --no-cache

# Don't run as root inside the container
RUN addgroup -S app && adduser -S app -G app
USER app

COPY --from=build /workspace/extracted/dependencies/ ./
COPY --from=build /workspace/extracted/spring-boot-loader/ ./
COPY --from=build /workspace/extracted/snapshot-dependencies/ ./
COPY --from=build /workspace/extracted/application/ ./

# The REST API and actuator endpoints
EXPOSE 8080

# Docker marks the container healthy once the app is ready for requests, and
# unhealthy after 3 failed checks in a row (`docker ps` shows which). Readiness
# leaves out Postgres and Kafka: if one of them is down the app is still running,
# and /actuator/health shows which one. BusyBox's wget is already in the image.
# The 90 s start period covers startup; checks then run every 5 s until the first
# one passes, and every 30 s after that.
HEALTHCHECK --start-period=90s --start-interval=5s --interval=30s --timeout=5s --retries=3 \
    CMD wget -q -O /dev/null http://localhost:8080/actuator/health/readiness || exit 1

# Size the heap from the container's memory limit
ENV JAVA_TOOL_OPTIONS="-XX:MaxRAMPercentage=75"
ENTRYPOINT ["java", "org.springframework.boot.loader.launch.JarLauncher"]
