# Event-Driven Polling System

A two-service Spring Boot polling/voting system built to demonstrate event-driven backend patterns:
**Spring Boot 3 · Kafka · Redis · PostgreSQL · JWT · Testcontainers · Docker**

The HTTP write path (Poll Service) is separated from asynchronous vote processing (Vote Processor).
Both PostgreSQL-to-Kafka publication and PostgreSQL-to-Redis counter updates use transactional outboxes.

---

## Architecture

<p align="center">
  <img src="docs/images/system.png"
       alt="Event-Driven Polling System Architecture"
       width="100%" />
</p>

The diagram is stored at `docs/images/system.png` and matches the implementation described below.

### Synchronous vs asynchronous flow

**Synchronous database work**

- Registration and login read/write `users` and return a JWT.
- Creating a poll writes `polls` and returns the created poll.
- Casting a vote validates the poll/option and writes `vote_acceptances` plus a
  `poll_outbox_events` row in one PostgreSQL transaction. The HTTP request returns
  `200 OK` after that transaction commits.
- Reading poll results performs a synchronous Redis read, with a synchronous
  PostgreSQL aggregation fallback.

**Asynchronous work**

- The Poll Service outbox relay publishes `VoteCastEvent` records to Kafka after
  the vote-acceptance transaction has committed.
- The Vote Processor consumes `vote_cast`, writes the `votes` projection,
  `outbox_events`, and `processed_events` in one transaction, then acknowledges
  the Kafka offset after the commit.
- The Vote Processor outbox relay applies the Redis counter update after that
  transaction commits. The vote-submission request does not wait for Kafka or
  Redis.

### The two transactional outboxes

1. **Poll Service: PostgreSQL to Kafka**
   - `vote_acceptances` and `poll_outbox_events` are written atomically when a
     vote is accepted.
   - `PollOutboxRelay` claims `PENDING` rows with
     `SELECT ... FOR UPDATE SKIP LOCKED` and a fencing claim token.
   - Kafka is called outside the database transaction. A row is marked
     `PUBLISHED` only after the broker acknowledges the send.
   - Failed sends use bounded exponential backoff and eventually park as
     `FAILED`. Abandoned `PROCESSING` rows are recovered after the stale-claim
     timeout.

2. **Vote Processor: PostgreSQL to Redis**
   - `votes`, `outbox_events`, and `processed_events` are written in the same
     transaction for a newly inserted vote.
   - `OutboxRelay` claims `PENDING` rows with the same
     `FOR UPDATE SKIP LOCKED` and claim-token pattern.
   - Redis is called outside the database transaction. A Lua script writes an
     idempotency marker keyed by the outbox row id and then performs `HINCRBY`
     on `poll:{pollId}:results`. If `HINCRBY` fails, the marker is removed so the
     row remains retryable.
   - A row is marked `DONE` only after the Redis script succeeds. Retries use
     exponential backoff and eventually park as `FAILED`.
   - The marker TTL defaults to a value derived from the retry, backoff, and
     stale-claim horizon (minimum 1 hour) and can be overridden with
     `OUTBOX_IDEMPOTENCY_MARKER_TTL_MS`.

This gives at-least-once delivery between PostgreSQL and Kafka/Redis, with
idempotent consumers and an idempotent Redis counter update.

### Redis results and PostgreSQL fallback

Redis is the primary live-results projection:

- Hash key: `poll:{pollId}:results`
- Hash field: `optionId`
- Hash value: counter as a string

`ResultsService` reads the Redis hash first. If Redis is unavailable **or the
hash is empty**, it falls back to a SQL aggregation over the `votes` table.
The Poll Service never writes Redis counters; only the Vote Processor outbox
relay does.

Because vote processing is asynchronous, a newly accepted vote may not appear
in Redis immediately. The PostgreSQL fallback also depends on the Vote
Processor having written the `votes` projection.

### Key Design Decisions

| Concern | Implementation |
|---------|----------------|
| One vote per user | `UNIQUE(poll_id, voter_id)` on `vote_acceptances` (API acceptance) and on `votes` (projection) |
| Duplicate API requests | Fast `existsByPollIdAndVoterId` check plus the database unique constraint; returns `409 Conflict` |
| Kafka redelivery | `processed_events` table keyed by `eventId`; `outbox_events.event_id` is also unique |
| Vote acceptance durability | `vote_acceptances` + `poll_outbox_events` in one transaction |
| Kafka publication | Transactional outbox relay with `FOR UPDATE SKIP LOCKED`, claim-token fencing, retries, and stale-claim recovery |
| Live tallies | Redis counters updated asynchronously through the Vote Processor's idempotent outbox relay |
| Redis read fallback | PostgreSQL `votes` aggregation when Redis is unavailable or the results hash is empty |
| Auth | Stateless JWT (HS256, 24h expiry by default), BCrypt password hashes |
| Fault tolerance | Resilience4j circuit breaker on Redis counter writes in the Vote Processor only |
| Observability | Actuator, Micrometer, Prometheus metrics, structured JSON logs outside `dev`/`test` |
| Production config safety | Fail-fast validators for required secrets, Kafka transport security, and Redis TLS |

A `database` circuit-breaker instance is declared in
`vote-processor/src/main/resources/application.yml`, but the application code
only references the `redis` instance (`@CircuitBreaker(name = "redis")` on
`RedisCounterService`). Do not assume database circuit-breaker behavior.

---

## Prerequisites

- **Java 17+**
- **Maven 3.9+**
- **Docker** for Testcontainers-based tests, and **Docker Compose** for the local stack
- **Git**

---

## Quick Start

### Option A: Docker Compose (local stack)

```bash
cd Event-Driven-Polling-System

# Start infrastructure and the Poll Service first
docker-compose up -d postgres zookeeper kafka redis poll-api

# Wait until poll-api is healthy, then start the Vote Processor
docker-compose up -d vote-processor

# Watch logs
docker-compose logs -f poll-api vote-processor

# Stop everything
docker-compose down -v
```

Services and ports:

| Service | URL / port |
|---------|------------|
| Poll API | http://localhost:8080 |
| Vote Processor | http://localhost:8082 |
| Poll Service health | http://localhost:8080/actuator/health |
| Poll Service metrics | http://localhost:8080/actuator/prometheus |
| Vote Processor health | http://localhost:8082/actuator/health |
| Vote Processor metrics | http://localhost:8082/actuator/prometheus |
| PostgreSQL | localhost:5432 (`polldb` / `polluser` / `pollpassword`) |
| Kafka | localhost:9092 (host listener), `kafka:29092` (container listener) |
| Zookeeper | localhost:2181 |
| Redis | localhost:6379 |

> **Local Kafka limitation:** Docker Compose runs a single Kafka broker
> (`KAFKA_BROKER_ID=1`), while both services declare `NewTopic` beans with
> **2 partitions and replication factor 2**. A single broker cannot satisfy
> replication factor 2, so KafkaAdmin topic creation may fail locally.
> The broker has `KAFKA_AUTO_CREATE_TOPICS_ENABLE=true`, so topics may still be
> auto-created with broker defaults, but that is broker-dependent. For
> deterministic local behavior, pre-create `vote_cast` and `vote_cast.DLT`
> with replication factor 1.
>
> The documented Aiven deployment is assumed to support the configured
> replication factor; this cannot be verified from the repository. Actual
> broker-side topic properties are provider-managed and are not guaranteed by
> the `NewTopic` declarations.

> **Fresh database startup order:** Both services use Flyway and
> `ddl-auto=validate` against the same database. The `votes` table is created by
> the Poll Service migration set. On a brand-new PostgreSQL volume, start
> `poll-api` first and wait for it to become healthy before starting
> `vote-processor`; otherwise the Vote Processor may validate before `votes`
> exists.
>
> The Docker Compose stack is not exercised by CI. CI runs Maven/Testcontainers,
> not `docker-compose`, so this local setup should be treated as a development
> convenience rather than a verified end-to-end environment.

### Option B: Run from source (requires local PostgreSQL/Kafka/Redis)

```bash
cd Event-Driven-Polling-System

# Build everything
mvn clean package -DskipTests

# Start poll-service first (dev profile seeds sample data)
java -jar poll-service/target/poll-service-*-exec.jar \
  --spring.profiles.active=dev \
  --spring.datasource.url=jdbc:postgresql://localhost:5432/polldb \
  --spring.datasource.username=polluser \
  --spring.datasource.password=pollpassword \
  --spring.kafka.bootstrap-servers=localhost:9092 \
  --spring.data.redis.host=localhost

# Then start vote-processor
java -jar vote-processor/target/vote-processor-*.jar \
  --spring.datasource.url=jdbc:postgresql://localhost:5432/polldb \
  --spring.datasource.username=polluser \
  --spring.datasource.password=pollpassword \
  --spring.kafka.bootstrap-servers=localhost:9092 \
  --spring.data.redis.host=localhost
```

The Poll Service `dev` profile enables data seeding and provides local defaults.
When connecting to a single local Kafka broker, the replication-factor-2
`NewTopic` limitation described above still applies; pre-create the topics with
replication factor 1 if topic creation fails.

---

## Demo Walkthrough (cURL)

### 1. Register a user

```bash
curl -s -X POST http://localhost:8080/api/auth/register \
  -H "Content-Type: application/json" \
  -d '{"name":"Alice","email":"alice@demo.com","password":"password123"}' | jq .
```

**Response: `201 Created`**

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

**Response: `201 Created`**

```json
{
  "pollId": "poll-uuid",
  "question": "Best programming language?",
  "options": [
    {"optionId": "opt-uuid-1", "text": "Java"},
    {"optionId": "opt-uuid-2", "text": "Python"}
  ],
  "status": "ACTIVE"
}
```

The create response does not include live vote counts. `voteCounts` is populated
by the poll detail and results endpoints.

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

`200 OK` means the vote acceptance and outbox row were committed. Kafka
publication and the Redis counter update happen asynchronously afterward.

### 6. Try voting again (duplicate — should return 409)

```bash
curl -s -X POST http://localhost:8080/api/polls/$POLL_ID/vote \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d "{\"optionId\": \"$OPTION_ID\"}"
# → 409 Conflict
```

### 7. View live results

```bash
curl -s http://localhost:8080/api/polls/$POLL_ID | jq '.voteCounts'
```

**Response shape:**

```json
{
  "opt-uuid-1": 1
}
```

Only options present in the selected source are returned. Options with no votes
are not guaranteed to appear. If Redis has no hash for the poll or is
unavailable, the Poll Service aggregates the `votes` table instead. A
just-accepted vote may take a short time to appear while the Vote Processor and
its outbox relay process it.

### 8. Check health and metrics

```bash
curl -s http://localhost:8080/actuator/health | jq .
curl -s http://localhost:8080/actuator/prometheus | grep "votes_"
curl -s http://localhost:8082/actuator/health | jq .
```

Micrometer converts counter names to Prometheus names with underscores, for
example `votes_submitted_total`.

---

## API Reference

| Method | Path | Auth | Success | Description |
|--------|------|------|---------|-------------|
| POST | `/api/auth/register` | No | `201 Created` | Register a user and return a JWT |
| POST | `/api/auth/login` | No | `200 OK` | Authenticate and return a JWT |
| POST | `/api/polls` | Yes | `201 Created` | Create a poll |
| GET | `/api/polls` | No | `200 OK` | List polls with pagination |
| GET | `/api/polls/{id}` | No | `200 OK` | Get a poll with live vote counts |
| POST | `/api/polls/{id}/vote` | Yes | `200 OK` | Accept a vote and enqueue it for processing |
| GET | `/api/polls/{id}/results` | No | `200 OK` | Get live results (same response shape as poll detail) |
| GET | `/actuator/health` | No | `200 OK` | Health endpoint |
| GET | `/actuator/prometheus` | No | `200 OK` | Prometheus metrics |
| GET | `/v3/api-docs` | No | `200 OK` | OpenAPI document |
| GET | `/swagger-ui/index.html` | No | `200 OK` | Swagger UI |

### Authentication

Protected endpoints require:

```http
Authorization: Bearer <jwt>
```

- Algorithm: HS256
- Default expiry: 24 hours (`JWT_EXPIRATION_MS=86400000`)
- Password storage: BCrypt
- Missing or invalid JWT on a protected endpoint: `401 Unauthorized`

### Request validation and status codes

- `400 Bad Request` — validation failure or an option that does not belong to the poll
- `401 Unauthorized` — missing/invalid JWT on a protected endpoint
- `404 Not Found` — poll does not exist
- `409 Conflict` — duplicate vote, closed/expired poll, or duplicate email
- `500 Internal Server Error` — unhandled server error

Errors use RFC 7807 `ProblemDetail` responses. Validation errors additionally
include an `errors` map of field name to message.

### Pagination

`GET /api/polls` returns a Spring `Page` JSON object:

- `content` — array of poll responses
- `pageable`, `totalElements`, `totalPages`, `size`, `number`, etc.
- Default page size: `20`
- Ordering: newest first by `createdAt`
- Query parameters: `page`, `size`, `sort`

List responses do not include live `voteCounts`; use the poll detail or results
endpoint for live counts.

### Request and response bodies

- `POST /api/auth/register` — `{ "name", "email", "password" }`; password length 8–72
- `POST /api/auth/login` — `{ "email", "password" }`
- `POST /api/polls` — `{ "question", "options": ["..."], "endTime": "ISO-8601 instant" }`; 2–10 options, end time in the future
- `POST /api/polls/{id}/vote` — `{ "optionId": "..." }`
- Auth responses — `{ "token", "tokenType": "Bearer", "userId", "email" }`

Swagger/OpenAPI endpoints are permitted by the security configuration and are
enabled in both the current `dev` and `prod` profile files.

---

## Kafka and Event Processing

### Topics declared by the applications

| Topic | Declared by | Partitions | Replication factor | Purpose |
|-------|-------------|------------|--------------------|---------|
| `vote_cast` | Poll Service `KafkaConfig` | 2 | 2 | Vote acceptance events consumed by the Vote Processor |
| `vote_cast.DLT` | Vote Processor `KafkaConsumerConfig` | 2 | 2 | Records that exhaust consumer retries or fail deserialization |

These are **application-side `NewTopic` requests**, not broker-side guarantees.
Existing topics are not resized by these declarations, and the actual partition
count and replication factor are controlled by the broker/provider. Docker
Compose's single broker cannot satisfy replication factor 2. Aiven's actual topic
configuration is provider-managed.

`KAFKA_TOPIC_VOTE_CAST` changes the Vote Processor consumer subscription, but the
Poll Service producer currently publishes to the constant `vote_cast` defined in
`KafkaConfig`. If you rename the topic, update both sides.

### Producer

- Poll Service uses `KafkaTemplate<String, VoteCastEvent>` with JSON serialization
- Message key: `pollId`
- `acks=all`
- `retries=3`
- `enable.idempotence=true`
- Kafka security properties are applied to the producer, consumer, and admin
  clients across the two services

### Consumer

- Group: `vote-processor-group` (`KAFKA_CONSUMER_GROUP`)
- `auto-offset-reset=earliest`
- `enable-auto-commit=false`
- Acknowledgment mode: `MANUAL_IMMEDIATE`
- Listener concurrency: `2` (one thread per partition)
- Processing is idempotent:
  - `processed_events` skips an already-seen `eventId`
  - `INSERT ... ON CONFLICT (poll_id, voter_id) DO NOTHING` protects the projection
  - one `outbox_events` row is created per newly inserted vote

### Retries and dead-letter handling

The consumer throws on processing failure and does not acknowledge the record.
`DefaultErrorHandler` applies:

- 3 in-process retries
- Exponential backoff: initial 1s, multiplier 2, maximum 5s
- `DeadLetterPublishingRecoverer` to `vote_cast.DLT`, preserving the source partition
- `setFailIfSendResultIsError(true)` so a failed DLT publication is not treated as recovered
- `setCommitRecovered(true)` so the offset advances only after successful DLT publication

Malformed JSON is handled by `ErrorHandlingDeserializer` and published to the DLT
as the original `byte[]`.

### Outbox relay defaults

| Relay | Source table | Target | Status values | Retry defaults |
|-------|--------------|--------|---------------|----------------|
| Poll Service | `poll_outbox_events` | Kafka `vote_cast` | `PENDING`, `PROCESSING`, `PUBLISHED`, `FAILED` | 10 attempts; base 1s, max 60s; stale claim 5 min; send timeout 30s |
| Vote Processor | `outbox_events` | Redis `poll:{pollId}:results` | `PENDING`, `PROCESSING`, `DONE`, `FAILED` | 10 attempts; base 1s, max 60s; stale claim 5 min; Lua idempotency marker |

Both relays use a random claim token per cycle. Status updates include the token
in the `WHERE` clause so a stale worker cannot overwrite a newer claim.

---

## Database and Flyway

### Tables

| Table | Owner / writer | Purpose |
|-------|----------------|---------|
| `users` | Poll Service | Users, BCrypt password hashes, unique email |
| `polls` | Poll Service | Poll question, JSONB options, start/end time, status, creator |
| `votes` | Created by Poll Service migration; written by Vote Processor | Vote projection used for results fallback and Redis updates |
| `vote_acceptances` | Poll Service | Authoritative accepted-vote record; unique `(poll_id, voter_id)` |
| `poll_outbox_events` | Poll Service | Kafka publication outbox; unique `event_id` |
| `processed_events` | Vote Processor | Kafka consumer idempotency; primary key `event_id` |
| `outbox_events` | Vote Processor | Redis counter-update outbox; unique `event_id` |

### Relationships and constraints

- `polls.creator_id` references `users(id)` with `ON DELETE CASCADE`
- `votes.poll_id` references `polls(poll_id)` and `votes.voter_id` references `users(id)`
- `vote_acceptances.poll_id` references `polls(poll_id)` and `vote_acceptances.voter_id` references `users(id)`
- `votes` and `vote_acceptances` both enforce `UNIQUE(poll_id, voter_id)`
- `polls.options` is a JSONB array of `{ "optionId", "text" }` objects
- `users.email` is unique
- `poll_outbox_events.event_id` and `outbox_events.event_id` are unique

### Flyway

Both services share one PostgreSQL database but use separate migration history
tables:

| Service | Migration location | History table | Baseline behavior |
|---------|--------------------|---------------|-------------------|
| Poll Service | `classpath:db/migration` | `flyway_schema_history_poll` | `baseline-on-migrate=false` |
| Vote Processor | `classpath:db/migration` | `flyway_schema_history_vp` | `baseline-on-migrate=true`, baseline version `0` |

- Hibernate runs with `ddl-auto=validate`; Flyway owns the schema.
- Poll Service migrations create `users`, `polls`, `votes`, `vote_acceptances`, and `poll_outbox_events`.
- Vote Processor migrations create `processed_events` and `outbox_events`.
- The root POM also defines `flyway-poll` and `flyway-vote` Maven profiles for running each migration set with its matching history table.

On an empty database, start the Poll Service first (or run its migrations first)
so the shared `users`, `polls`, and `votes` tables exist before the Vote
Processor validates its JPA entities.

### Transaction boundaries

- `PollService.createPoll` writes the poll in one transaction.
- `PollService.castVote` writes the acceptance and Kafka outbox row in one transaction.
- `VoteProcessingService.processVote` writes the vote projection, Redis outbox row,
  and processed-event marker in one transaction.
- Outbox relay claim/status updates are short transactions; Kafka and Redis calls
  happen outside those transactions.

---

## Running Tests

```bash
cd Event-Driven-Polling-System

# Full build and test suite. Requires Docker for Testcontainers.
mvn clean verify

# Container-backed integration, end-to-end, and profile-startup tests only.
# Requires Docker.
mvn test -Dtest='*IntegrationTest,*E2ETest,*ProfileStartupTest,*OutboxRelayRepositoryTest' -DfailIfNoTests=false

# Non-container tests only.
# These exclude the Testcontainers-based classes listed above.
mvn test -pl poll-service \
  -Dtest='!*IntegrationTest,!*ProfileStartupTest' \
  -DfailIfNoTests=false

mvn test -pl vote-processor -am \
  -Dtest='!*IntegrationTest,!*E2ETest,!*ProfileStartupTest,!OutboxRelayRepositoryTest' \
  -DfailIfNoTests=false
```

Notes:

- `vote-processor` has a test-scoped dependency on the `poll-service` module, so
  use `-am` when running it from the root reactor.
- The full suite includes Testcontainers PostgreSQL 15, Kafka
  (`confluentinc/cp-kafka:7.6.0`), and Redis 7 containers.
- JaCoCo is configured with an **80% instruction-coverage** `BUNDLE` check.
  DTO, entity, and event packages are excluded. The check runs during `verify`.
- Coverage reports are written to:
  - `poll-service/target/site/jacoco/index.html`
  - `vote-processor/target/site/jacoco/index.html`
- The CI workflow runs `mvn clean verify -B` on pushes and pull requests to
  `main` and `develop`, publishes JUnit and JaCoCo artifacts, and builds Docker
  images only for `main`. It does not deploy. This README does not assert a
  current CI pass/fail result.

---

## Dev Profile Sample Data

When running with the `dev` profile and `app.seed.enabled=true`, `DataSeeder`
seeds the following data. Seeding is idempotent: users are skipped if the email
already exists, and polls are only inserted when the `polls` table is empty.

| Field | Value |
|-------|-------|
| User 1 | `alice@example.com` / `password123` |
| User 2 | `bob@example.com` / `password123` |
| Poll 1 | "What is your favorite programming language?" (7 days) |
| Poll 2 | "Best pet for a software engineer?" (3 days) |

The `dev` profile also enables verbose logging and Swagger UI.

---

## Environment Variables

Production requires `SPRING_PROFILES_ACTIVE=prod`. Never commit real values.
`.env.example` documents the production-style variable names. Docker Compose
currently hardcodes local database, Kafka, and Redis values except for
`JWT_SECRET`.

### Common production settings for both services

The production validators fail fast on missing datasource settings, Kafka
bootstrap/protocol settings, SASL credentials when SASL is enabled, Redis
host/password, and disabled Redis TLS. The table also includes the normal
provider values.

| Variable | Description |
|----------|-------------|
| `SPRING_PROFILES_ACTIVE` | Must be `prod` on Render |
| `SPRING_DATASOURCE_URL` | Neon PostgreSQL JDBC URL, including SSL settings |
| `SPRING_DATASOURCE_USERNAME` | Database user |
| `SPRING_DATASOURCE_PASSWORD` | Database password |
| `KAFKA_BOOTSTRAP_SERVERS` | Aiven Kafka bootstrap server |
| `KAFKA_SECURITY_PROTOCOL` | `SASL_SSL` or `SSL` (validated in production) |
| `KAFKA_SASL_MECHANISM` | `SCRAM-SHA-256` or `SCRAM-SHA-512`, depending on Aiven credentials |
| `KAFKA_SASL_USERNAME` | Kafka SASL username (omit when using `KAFKA_SASL_JAAS_CONFIG`) |
| `KAFKA_SASL_PASSWORD` | Kafka SASL password (omit when using `KAFKA_SASL_JAAS_CONFIG`) |
| `KAFKA_SSL_TRUSTSTORE_TYPE` | Truststore type; set `PEM` when using the bundled `ca.pem` |
| `REDIS_HOST` | Upstash Redis hostname |
| `REDIS_PORT` | Upstash Redis port |
| `REDIS_PASSWORD` | Upstash Redis password |
| `REDIS_TLS_ENABLED` | Must be `true` in production |
| `REDIS_USERNAME` | Upstash Redis username (defaults to `default` in the prod profile) |

`KAFKA_SASL_JAAS_CONFIG` may be supplied instead of
`KAFKA_SASL_USERNAME`/`KAFKA_SASL_PASSWORD`; it takes precedence when set.

### Kafka TLS

`KAFKA_SSL_TRUSTSTORE_LOCATION` is optional in the configuration. The committed
CA certificate is bundled in the runtime image at `/app/ca.pem`; set
`KAFKA_SSL_TRUSTSTORE_LOCATION=/app/ca.pem` and
`KAFKA_SSL_TRUSTSTORE_TYPE=PEM` when using that bundled CA. If the location is
empty, Kafka uses the JVM trust store. Optional keystore variables also exist for
mutual-TLS providers:

- `KAFKA_SSL_TRUSTSTORE_PASSWORD`
- `KAFKA_SSL_KEYSTORE_LOCATION`
- `KAFKA_SSL_KEYSTORE_PASSWORD`
- `KAFKA_SSL_KEY_PASSWORD`
- `KAFKA_SSL_KEYSTORE_TYPE`
- `KAFKA_SSL_ENDPOINT_IDENTIFICATION_ALGORITHM` (default `HTTPS`)

### poll-service only

| Variable | Description |
|----------|-------------|
| `JWT_SECRET` | HS256 signing key, at least 32 bytes, not a known placeholder |
| `CORS_ALLOWED_ORIGINS` | Exact frontend origin; an empty list allows no browser origin |

Optional CORS variables: `CORS_ALLOWED_METHODS`, `CORS_ALLOWED_HEADERS`,
`CORS_EXPOSED_HEADERS`, `CORS_ALLOW_CREDENTIALS`, `CORS_MAX_AGE`.

### Optional runtime and tuning variables

| Variable | Default | Description |
|----------|---------|-------------|
| `PORT` | Render-assigned | Injected by Render; Spring binds to it |
| `SERVER_PORT` | `8080` / `8082` | Local fallback when `PORT` is absent |
| `APP_ENV` | `local` | Metrics environment tag |
| `JWT_EXPIRATION_MS` | `86400000` | JWT TTL |
| `SHUTDOWN_TIMEOUT` | `30s` | Graceful shutdown timeout |
| `KAFKA_CONSUMER_GROUP` | `vote-processor-group` | Vote Processor consumer group |
| `KAFKA_TOPIC_VOTE_CAST` | `vote_cast` | Vote Processor consumer topic |
| `KAFKA_TOPIC_VOTE_CAST_DLT` | `vote_cast.DLT` | Dead-letter topic |
| `DB_POOL_MAX_SIZE` / `DB_POOL_MIN_IDLE` | `10` / `2` | Hikari pool sizing |
| `DB_CONNECTION_TIMEOUT_MS` | `30000` | Hikari connection timeout |
| `DB_MAX_LIFETIME_MS` | `1800000` | Hikari max lifetime |
| `DB_KEEPALIVE_MS` | `300000` | Hikari keepalive |
| `DB_VALIDATION_TIMEOUT_MS` | `5000` | Hikari validation timeout |
| `POLL_CLOSE_INTERVAL_MS` | `60000` | Poll Service expired-poll scheduler interval |
| `APP_SEED_ENABLED` | `false` | Dev-only sample data seeding |
| `POLL_OUTBOX_*` | see `application.yml` | Poll Service outbox relay tuning |
| `OUTBOX_*` | see `application.yml` | Vote Processor outbox relay tuning |
| `REDIS_SSL_TRUSTSTORE_LOCATION` | empty | Optional Redis provider CA truststore |
| `REDIS_SSL_TRUSTSTORE_PASSWORD` | empty | Optional Redis truststore password |
| `REDIS_SSL_TRUSTSTORE_TYPE` | `PKCS12` | Optional Redis truststore type |

The Poll Service outbox variables are `POLL_OUTBOX_RELAY_ENABLED`,
`POLL_OUTBOX_POLL_INTERVAL_MS`, `POLL_OUTBOX_BATCH_SIZE`,
`POLL_OUTBOX_MAX_RETRIES`, `POLL_OUTBOX_BASE_BACKOFF_MS`,
`POLL_OUTBOX_MAX_BACKOFF_MS`, `POLL_OUTBOX_STALE_CLAIM_TIMEOUT_MS`, and
`POLL_OUTBOX_SEND_TIMEOUT_MS`.

The Vote Processor outbox variables are `OUTBOX_RELAY_ENABLED`,
`OUTBOX_POLL_INTERVAL_MS`, `OUTBOX_BATCH_SIZE`, `OUTBOX_MAX_RETRIES`,
`OUTBOX_BASE_BACKOFF_MS`, `OUTBOX_MAX_BACKOFF_MS`,
`OUTBOX_STALE_CLAIM_TIMEOUT_MS`, and `OUTBOX_IDEMPOTENCY_MARKER_TTL_MS`.

---

## Render Deployment

No `render.yaml`, Render blueprint, or automated deployment workflow is
committed to this repository. The service names below are deployment-time
choices; the Dockerfile paths and build-context requirements are verified from
the repository.

Both services are intended to run as Docker web services. Render must use the
repository root as the Docker build context because the Dockerfiles copy the
parent POM, both module POMs, and `ca.pem`.

| Service | Dockerfile | Health check |
|---------|------------|--------------|
| poll-service | `poll-service/Dockerfile` | `/actuator/health` |
| vote-processor | `vote-processor/Dockerfile` | `/actuator/health` |

Render injects `PORT`; both applications use it automatically. Set
`SPRING_PROFILES_ACTIVE=prod` and the environment variables listed above for each
service. `ca.pem` is the committed CA certificate used for the Aiven connection
and must be committed to the repository so Render and GitHub Actions can copy it
into the image.

The Vote Processor Dockerfile also copies `poll-service/src` because the
`vote-processor` module has a test-scoped dependency on the `poll-service` module
in the Maven reactor. Tests are not copied into the runtime image.

### External infrastructure

The documented deployment target uses:

- **Neon PostgreSQL** as the shared relational database
- **Aiven Kafka** as the message broker
- **Upstash Redis** over TLS as the results store

These provider resources and their free-tier limits are external to the
repository and cannot be verified from source. Neon PostgreSQL is shared by both
services, with separate Flyway history tables.

### Kafka topics and Redis TLS

- Poll Service creates the `vote_cast` topic; Vote Processor creates
  `vote_cast.DLT`.
- Both are configured with 2 partitions and replication factor 2.
- These are application-side requests; the actual Aiven topic properties are
  provider-managed.
- Upstash Redis uses TLS. Production startup validation requires
  `REDIS_TLS_ENABLED=true`.

### Render free-tier behavior

Render free web services can be suspended after inactivity. This matters for both
services:

- **Poll Service** cold-starts on the next API request.
- **Vote Processor** stops consuming Kafka while suspended. Kafka retains events
  according to the broker retention policy, so pending votes can be processed
  after it wakes, but live tallies will lag during the sleep period.

For continuous consumption, use an uptime ping, a paid always-on instance, or a
background-worker plan if the provider supports it. Provider free-tier quotas and
connection limits also apply.

Legacy Kubernetes manifests remain under `k8s/base` but are not used for the
Render deployment.

---

## Deployment Verification (maintainer-reported)

> These results were reported from manual testing against a deployed environment.
> They are not produced by CI, and the repository does not contain the deployment
> manifests, provider configuration, or credentials needed to reproduce them.
> Treat them as historical observations rather than verifiable test results.

Reported deployment target:

| Component | Technology | Provider |
|-----------|------------|----------|
| Poll API | Spring Boot 3 | Render |
| Vote Processor | Spring Boot 3 | Render |
| Relational Database | PostgreSQL | Neon |
| Message Broker | Apache Kafka | Aiven |
| Cache / Results Store | Redis | Upstash |
| Containerization | Docker | Render |

### Reported health

Both services were reported as deployed, with Actuator health endpoints reporting
`UP`. Reported dependency checks covered PostgreSQL connectivity, Redis
connectivity over TLS, and Kafka consumer-group initialization.

### Reported API checks

| Test | Expected result | Reported result |
|------|-----------------|-----------------|
| User registration | `201 Created` | Reported pass |
| User login and JWT generation | `200 OK` | Reported pass |
| Poll creation | `201 Created` | Reported pass |
| Poll retrieval | `200 OK` | Reported pass |
| Vote submission | `200 OK` | Reported pass |
| Duplicate vote submission | `409 Conflict` | Reported pass |
| Vote count aggregation | Incremented count | Reported pass |

### Reported asynchronous recovery test

1. A user submitted a vote while the Vote Processor was unavailable.
2. The Poll Service accepted the vote successfully.
3. The Vote Processor was brought back online.
4. The vote count subsequently increased to reflect the accepted vote.
5. A second user submitted another vote, and the count increased from 1 to 2.

This was reported as evidence that the system can continue accepting votes during
processor downtime and process pending work after recovery, with eventual
consistency between vote acceptance and the results projection.

### Reported duplicate-vote protection

A repeated vote submission by the same user for the same poll returned
`409 Conflict`. This verified the duplicate-vote prevention behavior at the API
level in the reported manual test.

Database-level verification of individual outbox and processed-event records in
the deployed environment has not been documented.

---

## Observability

### Metrics

Both services expose Prometheus metrics at `/actuator/prometheus` on their
respective ports. No Grafana provisioning or dashboards are included in the
repository; the metrics are intended for any Prometheus-compatible scraper.

Prometheus converts Micrometer names from dots to underscores, for example
`polls.created.total` becomes `polls_created_total`.

**Poll Service custom counters**

- `polls.created.total` — polls created
- `votes.submitted.total` — vote acceptances committed (before Kafka publication)
- `poll.outbox.events.enqueued.total` — outbox rows written with an accepted vote
- `poll.outbox.events.claimed.total` — outbox rows claimed by the relay
- `poll.outbox.events.published.total` — outbox rows acknowledged by Kafka
- `poll.outbox.events.publish.failures.total` — Kafka publication failures
- `poll.outbox.events.failed.total` — failed attempts recorded by the relay
- `poll.outbox.events.recovered.total` — stale `PROCESSING` rows recovered
- `poll.outbox.events.exhausted.total` — rows parked as `FAILED` after retry exhaustion
- `poll.outbox.events.fenced.total` — status updates rejected by claim-token fencing
- `poll.outbox.events.status.update.failures.total` — failures while recording an outbox outcome

**Vote Processor custom counters**

- `votes.processed.total` — votes inserted into the projection and queued for Redis
- `votes.skipped.duplicate.total` — duplicate Kafka events or duplicate votes skipped
- `votes.processing.errors.total` — non-duplicate vote insert errors
- `outbox.events.claimed.total` — outbox rows claimed by the Redis relay
- `outbox.events.processed.total` — outbox rows successfully applied to Redis and marked `DONE`
- `outbox.events.idempotent.skip.total` — Redis Lua marker prevented a duplicate increment
- `outbox.events.failed.total` — failed Redis delivery attempts
- `outbox.events.recovered.total` — stale `PROCESSING` rows recovered
- `outbox.events.exhausted.total` — rows parked as `FAILED` after retry exhaustion
- `outbox.events.fenced.total` — status updates rejected by claim-token fencing
- `outbox.events.circuit.open.total` — Redis circuit breaker rejected a call
- `outbox.events.status.update.failures.total` — failures while recording an outbox outcome

### Health details

- `management.endpoints.web.exposure.include=health,prometheus`
- Production profile: `show-details=never`, `show-components=never`, health probes enabled
- Base configuration: `show-details=when-authorized`

### Structured JSON logging

In non-`dev`, non-`test` profiles, both services emit JSON logs through
`logback-spring.xml` with the Logstash encoder. The JSON includes `timestamp`,
`level`, `logger`, `message`, MDC fields, arguments, stack traces, and a
`service` field from `spring.application.name`.

MDC fields differ by service and code path:

| Service / path | MDC fields |
|----------------|------------|
| Poll Service HTTP requests | `traceId`, `userId` (when authenticated) |
| Poll Service outbox relay | `outboxId`, `eventId`, `retryCount` |
| Vote Processor Kafka consumer | `eventId`, `pollId` |

The Poll Service also returns the generated trace id in the `X-Trace-Id`
response header; CORS exposes that header through `CORS_EXPOSED_HEADERS`.

Example Poll Service request log:

```json
{
  "timestamp": "2026-11-20T10:30:00Z",
  "level": "INFO",
  "logger": "com.polling.service.PollService",
  "message": "Queued VoteCastEvent ...",
  "traceId": "a1b2c3d4",
  "userId": "user-uuid",
  "service": "poll-service"
}
```

---

## Project Structure

```
Event-Driven-Polling-System/
├── pom.xml                              # Parent POM (multi-module, JaCoCo, Flyway profiles)
├── docker-compose.yml                   # Local development stack
├── .env.example                         # Production-style environment template
├── .dockerignore
├── .gitignore
├── ca.pem                               # Committed CA certificate
├── lombok.config
├── README.md
├── docs/
│   └── images/
│       └── system.png                   # Architecture diagram
├── .github/
│   └── workflows/
│       └── ci.yml                       # Build/test/package CI pipeline
├── k8s/
│   └── base/                            # Legacy Kubernetes/Kustomize manifests
│       ├── kustomization.yaml
│       ├── namespace.yaml
│       ├── secrets.yaml
│       ├── poll-service.yaml
│       └── vote-processor.yaml
├── poll-service/
│   ├── pom.xml
│   ├── Dockerfile
│   └── src/
│       ├── main/
│       │   ├── java/com/polling/
│       │   │   ├── PollServiceApplication.java
│       │   │   ├── config/              # Security, CORS, Kafka, Redis, OpenAPI, seeding, validators
│       │   │   ├── controller/          # AuthController, PollController
│       │   │   ├── dto/                 # Auth, poll, and vote request/response DTOs
│       │   │   ├── entity/              # User, Poll, Vote, VoteAcceptance, PollOutboxEvent
│       │   │   ├── event/               # VoteCastEvent
│       │   │   ├── exception/           # Custom exceptions + GlobalExceptionHandler
│       │   │   ├── outbox/              # Poll outbox relay, repository, properties, recovery
│       │   │   ├── repository/          # Spring Data JPA repositories
│       │   │   ├── security/            # JwtTokenProvider, JwtAuthenticationFilter
│       │   │   └── service/             # AuthService, PollService, ResultsService
│       │   └── resources/
│       │       ├── application.yml
│       │       ├── application-dev.yml
│       │       ├── application-prod.yml
│       │       ├── logback-spring.xml
│       │       └── db/migration/
│       │           ├── V1__init_schema.sql
│       │           └── V2__vote_acceptance_outbox.sql
│       └── test/
│           ├── java/com/polling/
│           │   ├── config/              # Unit + Testcontainers profile tests
│           │   ├── integration/         # PollApiIntegrationTest
│           │   ├── outbox/              # Outbox relay unit tests
│           │   ├── security/            # JWT tests
│           │   └── service/             # AuthServiceTest, PollServiceTest
│           └── resources/
│               └── application-test.yml
├── vote-processor/
│   ├── pom.xml
│   ├── Dockerfile
│   └── src/
│       ├── main/
│       │   ├── java/com/voteprocessor/
│       │   │   ├── VoteProcessorApplication.java
│       │   │   ├── config/              # Kafka consumer/producer/admin, Redis, validators
│       │   │   ├── consumer/            # VoteKafkaConsumer
│       │   │   ├── entity/              # Vote, ProcessedEvent, OutboxEvent
│       │   │   ├── event/               # VoteCastEvent
│       │   │   ├── outbox/              # Redis outbox relay, repository, properties, payload
│       │   │   ├── repository/          # VoteRepository, ProcessedEventRepository, OutboxRepository
│       │   │   └── service/             # VoteProcessingService, RedisCounterService
│       │   └── resources/
│       │       ├── application.yml
│       │       ├── application-dev.yml
│       │       ├── application-prod.yml
│       │       ├── logback-spring.xml
│       │       └── db/migration/
│       │           ├── V1__init_schema.sql
│       │           └── V2__outbox.sql
│       └── test/
│           ├── java/com/voteprocessor/
│           │   ├── config/              # Unit + Testcontainers profile tests
│           │   ├── consumer/            # VoteKafkaConsumerTest
│           │   ├── integration/         # VoteProcessorIntegrationTest, FullVotingWorkflowE2ETest
│           │   ├── outbox/              # Outbox relay and repository tests
│           │   └── service/             # VoteProcessingService and Redis counter tests
│           └── resources/
│               ├── application-test.yml
│               ├── db/test-schema.sql
│               ├── db/poll-e2e-migration/
│               └── db/vote-e2e-migration/
```
