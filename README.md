# Event-Driven Polling System

A production-grade real-time polling/voting platform demonstrating modern Java backend skills:
**Spring Boot 3 · Kafka · Redis · PostgreSQL · JWT · Testcontainers · Docker · Render**

---

## Architecture

<p align="center">
  <img src="docs/images/system.png"
       alt="Event-Driven Polling System Architecture"
       width="100%" />
</p>

### Key Design Decisions

| Concern | Solution |
|---------|----------|
| One vote per user | `UNIQUE(poll_id, voter_id)` DB constraint |
| Kafka redelivery | `processed_events` table (eventId idempotency) |
| Live tallies | Redis `HINCRBY poll:{id}:results {option} 1` |
| Auth | Stateless JWT (HS256, 24h expiry) |
| Fault tolerance | Resilience4j circuit breakers on Redis/DB |
| Observability | Actuator + Micrometer + Prometheus + JSON logs |

---

## Prerequisites

- **Java 17+**
- **Maven 3.9+**
- **Docker & Docker Compose** (for local dev)
- **Git**

---

## Quick Start

### Option A: Docker Compose (recommended)

```bash
cd polling-system

# Start all services (Postgres, Kafka, Redis, poll-api, vote-processor)
docker-compose up -d

# Watch logs
docker-compose logs -f poll-api vote-processor

# Stop everything
docker-compose down -v
```

Services:
- Poll API:        http://localhost:8080
- Vote Processor:  http://localhost:8082
- Health check:    http://localhost:8080/actuator/health
- Prometheus:      http://localhost:8080/actuator/prometheus

### Option B: Run from source (requires local Postgres/Kafka/Redis)

```bash
cd polling-system

# Build everything
mvn clean package -DskipTests

# Start poll-service (dev profile seeds sample data)
java -jar poll-service/target/poll-service-*-exec.jar \
  --spring.profiles.active=dev \
  --spring.datasource.url=jdbc:postgresql://localhost:5432/polldb \
  --spring.datasource.username=polluser \
  --spring.datasource.password=pollpassword \
  --spring.kafka.bootstrap-servers=localhost:9092 \
  --spring.data.redis.host=localhost

# Start vote-processor
java -jar vote-processor/target/vote-processor-*.jar \
  --spring.datasource.url=jdbc:postgresql://localhost:5432/polldb \
  --spring.datasource.username=polluser \
  --spring.datasource.password=pollpassword \
  --spring.kafka.bootstrap-servers=localhost:9092 \
  --spring.data.redis.host=localhost
```

---

## Demo Walkthrough (cURL)

### 1. Register a user

```bash
curl -s -X POST http://localhost:8080/api/auth/register \
  -H "Content-Type: application/json" \
  -d '{"name":"Alice","email":"alice@demo.com","password":"password123"}' | jq .
```

**Response:**
```json
{
  "token": "eyJhbGciOiJIUzI1NiJ9...",
  "tokenType": "Bearer",
  "userId": "uuid-here",
  "email": "alice@demo.com"
}
```

### 2. Save the token

```bash
TOKEN="eyJhbGciOiJIUzI1NiJ9..."
```

### 3. Create a poll

```bash
curl -s -X POST http://localhost:8080/api/polls \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
    "question": "Best programming language?",
    "options": ["Java", "Python", "Go", "Rust"],
    "endTime": "2027-01-01T00:00:00Z"
  }' | jq .
```

**Response:**
```json
{
  "pollId": "poll-uuid",
  "question": "Best programming language?",
  "options": [
    {"optionId": "opt-uuid-1", "text": "Java"},
    {"optionId": "opt-uuid-2", "text": "Python"},
    ...
  ],
  "status": "ACTIVE"
}
```

### 4. Save the pollId and an optionId

```bash
POLL_ID="poll-uuid"
OPTION_ID="opt-uuid-1"
```

### 5. Cast a vote

```bash
curl -s -X POST http://localhost:8080/api/polls/$POLL_ID/vote \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d "{\"optionId\": \"$OPTION_ID\"}"
# → 200 OK
```

### 6. Try voting again (duplicate — should return 409)

```bash
curl -s -X POST http://localhost:8080/api/polls/$POLL_ID/vote \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d "{\"optionId\": \"$OPTION_ID\"}"
# → 409 Conflict
```

### 7. View live results (from Redis)

```bash
curl -s http://localhost:8080/api/polls/$POLL_ID | jq '.voteCounts'
```

**Response:**
```json
{
  "opt-uuid-1": 1,
  "opt-uuid-2": 0,
  "opt-uuid-3": 0,
  "opt-uuid-4": 0
}
```

### 8. Check health & metrics

```bash
curl -s http://localhost:8080/actuator/health | jq .
curl -s http://localhost:8080/actuator/prometheus | grep "votes_"
```

---

## API Reference

| Method | Path | Auth | Description |
|--------|------|------|-------------|
| POST | `/api/auth/register` | No | Register (returns JWT) |
| POST | `/api/auth/login` | No | Login (returns JWT) |
| POST | `/api/polls` | Yes | Create poll |
| GET | `/api/polls` | No | List polls (paginated) |
| GET | `/api/polls/{id}` | No | Get poll + live counts |
| POST | `/api/polls/{id}/vote` | Yes | Cast vote |
| GET | `/api/polls/{id}/results` | No | Get results |
| GET | `/actuator/health` | No | Health check |
| GET | `/actuator/prometheus` | No | Prometheus metrics |

---

## Running Tests

```bash
cd polling-system

# All tests (requires Docker for Testcontainers)
mvn clean verify

# Unit tests only (no Docker needed)
mvn test -pl poll-service -Dtest="**/*Test" -DfailIfNoTests=false
mvn test -pl vote-processor -Dtest="**/*Test" -DfailIfNoTests=false

# Integration tests only
mvn test -pl poll-service -Dtest="**/*IntegrationTest"
mvn test -pl vote-processor -Dtest="**/*IntegrationTest"

# Coverage report (target/site/jacoco/index.html)
mvn clean verify
open poll-service/target/site/jacoco/index.html
```

---

## Dev Profile Sample Data

When running with `--spring.profiles.active=dev` (or `APP_SEED_ENABLED=true`), the following data is seeded:

| Field | Value |
|-------|-------|
| User 1 | alice@example.com / password123 |
| User 2 | bob@example.com / password123 |
| Poll 1 | "What is your favorite programming language?" (7 days) |
| Poll 2 | "Best pet for a software engineer?" (3 days) |

---

## Environment Variables

Production requires `SPRING_PROFILES_ACTIVE=prod`. Never commit real values.

### Required by both services

| Variable | Description |
|----------|-------------|
| `SPRING_PROFILES_ACTIVE` | Must be `prod` on Render |
| `SPRING_DATASOURCE_URL` | Neon PostgreSQL JDBC URL, including SSL settings |
| `SPRING_DATASOURCE_USERNAME` | Neon database user |
| `SPRING_DATASOURCE_PASSWORD` | Neon database password |
| `KAFKA_BOOTSTRAP_SERVERS` | Aiven Kafka bootstrap server |
| `KAFKA_SECURITY_PROTOCOL` | `SASL_SSL` |
| `KAFKA_SASL_MECHANISM` | `SCRAM-SHA-256` |
| `KAFKA_SASL_USERNAME` | Aiven Kafka username |
| `KAFKA_SASL_PASSWORD` | Aiven Kafka password |
| `KAFKA_SSL_TRUSTSTORE_LOCATION` | `/app/ca.pem` |
| `KAFKA_SSL_TRUSTSTORE_TYPE` | `PEM` |
| `REDIS_HOST` | Upstash Redis hostname |
| `REDIS_PORT` | Upstash Redis port |
| `REDIS_PASSWORD` | Upstash Redis password |
| `REDIS_TLS_ENABLED` | `true` |
| `REDIS_USERNAME` | Upstash Redis username (`default`) |

`KAFKA_SASL_JAAS_CONFIG` may be supplied instead of the Kafka username/password pair. Optional Kafka/Redis truststore variables exist for private CA providers.

### poll-service only

| Variable | Description |
|----------|-------------|
| `JWT_SECRET` | HS256 signing key, at least 32 bytes, not a placeholder |
| `CORS_ALLOWED_ORIGINS` | Exact frontend origin |

### Optional

| Variable | Default | Description |
|----------|---------|-------------|
| `PORT` | Render-assigned | Injected by Render |
| `SERVER_PORT` | `8080` / `8082` | Local fallback when `PORT` is absent |
| `APP_ENV` | `local` | Metrics environment tag |
| `JWT_EXPIRATION_MS` | `86400000` | JWT TTL |
| `KAFKA_CONSUMER_GROUP` | `vote-processor-group` | Vote Processor consumer group |
| `KAFKA_TOPIC_VOTE_CAST` | `vote_cast` | Vote topic |
| `KAFKA_TOPIC_VOTE_CAST_DLT` | `vote_cast.DLT` | Dead-letter topic |
| `DB_POOL_MAX_SIZE` / `DB_POOL_MIN_IDLE` | `10` / `2` | Hikari pool sizing |

---

## Render Deployment

Both services run as Docker web services. Render must use the repository root as
the Docker build context because the Dockerfiles copy the parent POM, both module
POMs, and `ca.pem`.

| Service | Dockerfile | Health check |
|---------|------------|--------------|
| poll-service | `poll-service/Dockerfile` | `/actuator/health` |
| vote-processor | `vote-processor/Dockerfile` | `/actuator/health` |

Render injects `PORT`; both applications use it automatically. Set
`SPRING_PROFILES_ACTIVE=prod` and the environment variables listed above for each
service. `ca.pem` is the public Aiven CA certificate and must be committed to the
repository so Render and GitHub Actions can copy it into the image.

The applications create `vote_cast` and `vote_cast.DLT` with 2 partitions and
replication factor 2, matching Aiven. Upstash Redis uses TLS; Neon PostgreSQL is
shared by both services, with separate Flyway history tables.

Render free web services can sleep after inactivity. Vote Processor must remain
awake to consume Kafka continuously; use an uptime ping, a paid always-on
instance, or a background-worker plan if continuous consumption is required.

Legacy Kubernetes manifests remain under `k8s/base` but are not used for the
Render deployment.

---

## Production Deployment Verification

The application has been deployed and tested using the following infrastructure:

| Component | Technology | Provider |
|---|---|---|
| Poll API | Spring Boot 3 | Render |
| Vote Processor | Spring Boot 3 | Render |
| Relational Database | PostgreSQL | Neon |
| Message Broker | Apache Kafka | Aiven |
| Cache / Results Store | Redis | Upstash |
| Containerization | Docker | Render |

### Deployment Health

Both microservices were deployed successfully and their Actuator health endpoints reported `UP`.

The following dependencies were verified:

- PostgreSQL connectivity
- Redis connectivity over TLS
- Kafka consumer group initialization

### End-to-End API Testing

The following operations were successfully tested against the deployed Poll API:

| Test | Expected Result | Observed Result |
|---|---|---|
| User registration | 201 Created | Passed |
| User login and JWT generation | 200 OK | Passed |
| Poll creation | 201 Created | Passed |
| Poll retrieval | 200 OK | Passed |
| Vote submission | 200 OK | Passed |
| Duplicate vote submission | 409 Conflict | Passed |
| Vote count aggregation | Incremented count | Passed |

### Asynchronous Processing and Recovery Test

A failure-recovery scenario was tested:

1. A user submitted a vote while the Vote Processor was unavailable.
2. The Poll API accepted the vote successfully.
3. The Vote Processor was brought back online.
4. The vote count subsequently increased to reflect the accepted vote.
5. A second user submitted another vote, and the count increased from 1 to 2.

This demonstrated the observed ability of the system to continue accepting votes during processor downtime and process pending work after recovery.

It also demonstrated eventual consistency between vote acceptance and the results projection.

### Duplicate Vote Protection

A repeated vote submission by the same user for the same poll returned:

`409 Conflict`

This verified the duplicate-vote prevention behavior at the API level.

### Testing Notes

These results represent observed production behavior during manual testing. Database-level verification of individual outbox and processed-event records has not yet been documented.

---

## Observability

### Prometheus + Grafana

The poll-service exposes metrics at `/actuator/prometheus`.

Custom metrics:
- `polls.created.total` — total polls created
- `votes.submitted.total` — votes submitted to Kafka
- `votes.processed.total` — votes processed by VoteProcessor
- `votes.skipped.duplicate.total` — Kafka duplicate events skipped
- `votes.redis.fallback.total` — Redis circuit breaker activations

### Structured JSON Logging

In non-dev profiles, all logs are JSON with MDC fields:
```json
{
  "timestamp": "2026-11-20T10:30:00Z",
  "level": "INFO",
  "logger": "com.polling.service.PollService",
  "message": "Published VoteCastEvent ...",
  "traceId": "a1b2c3d4",
  "userId": "user-uuid",
  "service": "poll-service"
}
```

---

## Project Structure

```
polling-system/
├── pom.xml                          # Parent POM (multi-module)
├── docker-compose.yml               # Local dev stack
├── poll-service/
│   ├── pom.xml
│   ├── Dockerfile
│   └── src/
│       ├── main/java/com/polling/
│       │   ├── config/              # Security, Kafka, Redis, DataSeeder
│       │   ├── controller/          # AuthController, PollController
│       │   ├── dto/                 # Request/Response DTOs
│       │   ├── entity/              # User, Poll, Vote
│       │   ├── event/               # VoteCastEvent
│       │   ├── exception/           # Custom exceptions + GlobalExceptionHandler
│       │   ├── repository/          # Spring Data JPA repos
│       │   ├── security/            # JwtTokenProvider, JwtAuthenticationFilter
│       │   └── service/             # AuthService, PollService, ResultsService
│       └── test/
│           ├── service/             # Unit tests (Mockito)
│           ├── security/            # JWT tests
│           └── integration/         # Testcontainers integration tests
├── vote-processor/
│   ├── pom.xml
│   ├── Dockerfile
│   └── src/
│       ├── main/java/com/voteprocessor/
│       │   ├── config/              # Kafka consumer config, Redis
│       │   ├── consumer/            # VoteKafkaConsumer
│       │   ├── entity/              # Vote, ProcessedEvent
│       │   ├── event/               # VoteCastEvent (deserialization)
│       │   ├── repository/          # VoteRepository, ProcessedEventRepository
│       │   └── service/             # VoteProcessingService
│       └── test/
│           ├── service/             # Unit tests
│           └── integration/         # Testcontainers integration tests
├── k8s/
│   └── base/                        # Kubernetes manifests (Kustomize)
└── .github/
    └── workflows/ci.yml             # GitHub Actions CI pipeline
```
