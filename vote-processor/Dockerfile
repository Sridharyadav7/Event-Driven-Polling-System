# syntax=docker/dockerfile:1

# Stage 1: Build the Vote Processor module. Poll Service is compiled because the
# vote-processor test-scope dependency is part of the Maven reactor, but only
# the vote-processor jar is copied into the runtime image.
FROM maven:3.9-eclipse-temurin-17-alpine AS builder
WORKDIR /workspace

# Copy the parent and all module POMs first so Maven can resolve the reactor.
COPY pom.xml ./pom.xml
COPY poll-service/pom.xml ./poll-service/pom.xml
COPY vote-processor/pom.xml ./vote-processor/pom.xml

RUN --mount=type=cache,target=/root/.m2 \
    mvn -B -pl vote-processor -am dependency:go-offline -DskipTests

# Poll Service sources are needed because vote-processor has a test-scoped
# dependency on the poll-service module in the reactor. Tests are not compiled
# into or copied to the runtime image.
COPY poll-service/src ./poll-service/src
COPY vote-processor/src ./vote-processor/src

RUN --mount=type=cache,target=/root/.m2 \
    mvn -B -pl vote-processor -am clean package -Dmaven.test.skip=true

# Stage 2: Lightweight Java 17 runtime.
FROM eclipse-temurin:17-jre-alpine
WORKDIR /app

RUN addgroup -S appgroup && adduser -S appuser -G appgroup

COPY --from=builder /workspace/vote-processor/target/vote-processor-*.jar app.jar
COPY --chown=appuser:appgroup ca.pem /app/ca.pem

USER appuser

EXPOSE 10000

HEALTHCHECK --interval=30s --timeout=5s --start-period=45s --retries=3 \
    CMD wget -q -O - "http://localhost:${PORT:-8082}/actuator/health" | grep -q '"status":"UP"' || exit 1

ENTRYPOINT ["java", \
  "-XX:+UseContainerSupport", \
  "-XX:MaxRAMPercentage=75.0", \
  "-Djava.security.egd=file:/dev/./urandom", \
  "-jar", "app.jar"]
