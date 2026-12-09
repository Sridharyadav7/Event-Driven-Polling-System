# syntax=docker/dockerfile:1

# Stage 1: Build the Poll Service module and its reactor dependencies.
FROM maven:3.9-eclipse-temurin-17-alpine AS builder
WORKDIR /workspace

# Copy the parent and all module POMs first so Maven can resolve the reactor.
COPY pom.xml ./pom.xml
COPY poll-service/pom.xml ./poll-service/pom.xml
COPY vote-processor/pom.xml ./vote-processor/pom.xml

RUN --mount=type=cache,target=/root/.m2 \
    mvn -B -pl poll-service -am dependency:go-offline -DskipTests

COPY poll-service/src ./poll-service/src

RUN --mount=type=cache,target=/root/.m2 \
    mvn -B -pl poll-service -am clean package -Dmaven.test.skip=true

# Stage 2: Lightweight Java 17 runtime.
FROM eclipse-temurin:17-jre-alpine
WORKDIR /app

RUN addgroup -S appgroup && adduser -S appuser -G appgroup

COPY --from=builder /workspace/poll-service/target/poll-service-*-exec.jar app.jar
COPY --chown=appuser:appgroup ca.pem /app/ca.pem

USER appuser

EXPOSE 10000

HEALTHCHECK --interval=30s --timeout=5s --start-period=45s --retries=3 \
    CMD wget -q -O - "http://localhost:${PORT:-8080}/actuator/health" | grep -q '"status":"UP"' || exit 1

ENTRYPOINT ["java", \
  "-XX:+UseContainerSupport", \
  "-XX:MaxRAMPercentage=75.0", \
  "-Djava.security.egd=file:/dev/./urandom", \
  "-jar", "app.jar"]
