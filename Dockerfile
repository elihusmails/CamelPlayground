# syntax=docker/dockerfile:1

# ---- Stage 1: build the jar with Maven -------------------------------------
FROM maven:3.9-eclipse-temurin-21 AS build
WORKDIR /workspace

# Download dependencies into their own layer, so editing code doesn't
# re-download them. This is a normal layer (not a RUN --mount=type=cache)
# on purpose: CI's layer cache saves layers but not cache mounts, so with a
# mount a cached go-offline layer left ~/.m2 empty for the next step.
COPY pom.xml .
RUN mvn -B -q dependency:go-offline

COPY src ./src
# Tests run in CI's `mvn verify` step, not in the image build
RUN mvn -B -q package -DskipTests

# Split the fat jar into layers (dependencies rarely change, our classes often),
# so rebuilt images reuse the big dependency layer.
RUN java -Djarmode=tools -jar target/camel-playground-*.jar \
        extract --layers --launcher --destination extracted

# ---- Stage 2: small runtime image with just a JRE --------------------------
FROM eclipse-temurin:21-jre-alpine
WORKDIR /app

# Don't run as root inside the container
RUN addgroup -S app && adduser -S app -G app
USER app

COPY --from=build /workspace/extracted/dependencies/ ./
COPY --from=build /workspace/extracted/spring-boot-loader/ ./
COPY --from=build /workspace/extracted/snapshot-dependencies/ ./
COPY --from=build /workspace/extracted/application/ ./

# Size the heap from the container's memory limit
ENV JAVA_TOOL_OPTIONS="-XX:MaxRAMPercentage=75"
ENTRYPOINT ["java", "org.springframework.boot.loader.launch.JarLauncher"]
