package com.voteprocessor.integration;

import com.voteprocessor.entity.OutboxEvent;
import com.voteprocessor.event.VoteCastEvent;
import com.voteprocessor.outbox.OutboxRelay;
import com.voteprocessor.outbox.OutboxRelayProperties;
import com.voteprocessor.outbox.OutboxRelayService;
import com.voteprocessor.outbox.StaleRecoveryResult;
import com.voteprocessor.repository.OutboxRepository;
import com.voteprocessor.repository.ProcessedEventRepository;
import com.voteprocessor.repository.VoteRepository;
import com.voteprocessor.service.RedisCounterService;
import com.voteprocessor.service.VoteProcessingService;
import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.*;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.nio.charset.StandardCharsets;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

/**
 * End-to-end integration test for the VoteProcessor:
 * - Publishes VoteCastEvents to Kafka.
 * - Verifies VoteProcessor writes the vote, outbox row and processed_events atomically.
 * - Verifies the outbox relay eventually updates Redis.
 * - Verifies idempotency: duplicate events and duplicate votes.
 */
@SpringBootTest
@Testcontainers
@ActiveProfiles("test")
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class VoteProcessorIntegrationTest {

    @Container
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:15-alpine")
            .withDatabaseName("testdb")
            .withUsername("testuser")
            .withPassword("testpass")
            .withInitScript("db/test-schema.sql");

    @Container
    static KafkaContainer kafka = new KafkaContainer(
            DockerImageName.parse("confluentinc/cp-kafka:7.6.0"))
            .withStartupTimeout(Duration.ofMinutes(3));

    @Container
    @SuppressWarnings("resource")
    static GenericContainer<?> redis = new GenericContainer<>("redis:7-alpine")
            .withExposedPorts(6379);

    @DynamicPropertySource
    static void props(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", postgres::getJdbcUrl);
        registry.add("spring.datasource.username", postgres::getUsername);
        registry.add("spring.datasource.password", postgres::getPassword);
        registry.add("spring.kafka.bootstrap-servers", kafka::getBootstrapServers);
        registry.add("spring.data.redis.host", redis::getHost);
        registry.add("spring.data.redis.port", () -> redis.getMappedPort(6379));
    }

    @Autowired ProcessedEventRepository processedEventRepository;
    @Autowired VoteRepository voteRepository;
    @Autowired OutboxRepository outboxRepository;
    @Autowired RedisCounterService redisCounterService;
    @Autowired RedisTemplate<String, String> redisTemplate;
    @Autowired KafkaTemplate<String, VoteCastEvent> kafkaTemplate;
    @Autowired VoteProcessingService voteProcessingService;
    @Autowired PlatformTransactionManager transactionManager;
    @Autowired CircuitBreakerRegistry circuitBreakerRegistry;
    @Autowired JdbcTemplate jdbcTemplate;
    @Autowired OutboxRelayService outboxRelayService;
    @Autowired OutboxRelayProperties outboxRelayProperties;

    static final UUID POLL_ID   = UUID.fromString("11111111-1111-1111-1111-111111111111");
    static final UUID VOTER_ID  = UUID.fromString("22222222-2222-2222-2222-222222222222");
    static final String OPTION_BLUE = "opt-blue";
    static final String OPTION_DUP  = "opt-dup";

    @Test
    @Order(1)
    void processesNewVoteEvent_createsOutboxAndUpdatesRedis() {
        UUID eventId = UUID.randomUUID();
        VoteCastEvent event = VoteCastEvent.builder()
                .eventId(eventId)
                .pollId(POLL_ID)
                .voterId(VOTER_ID)
                .optionId(OPTION_BLUE)
                .timestamp(Instant.now())
                .build();

        kafkaTemplate.send("vote_cast", POLL_ID.toString(), event);

        await().atMost(15, TimeUnit.SECONDS).untilAsserted(() ->
                assertThat(processedEventRepository.existsByEventId(eventId)).isTrue());

        // The outbox row is committed in the same transaction as the vote.
        await().atMost(15, TimeUnit.SECONDS).untilAsserted(() -> {
            OutboxEvent outbox = outboxRepository.findByEventId(eventId).orElseThrow();
            assertThat(outbox.getStatus()).isEqualTo(OutboxEvent.Status.DONE);
        });

        // Redis is updated asynchronously by the relay.
        await().atMost(15, TimeUnit.SECONDS).untilAsserted(() ->
                assertThat(redisCount(POLL_ID, OPTION_BLUE)).isEqualTo(1L));
    }

    @Test
    @Order(2)
    void duplicateEventIsIgnored_onlyOneProcessedEventAndOneOutbox() {
        UUID eventId = UUID.randomUUID();
        UUID newVoter = UUID.randomUUID();
        VoteCastEvent event = VoteCastEvent.builder()
                .eventId(eventId)
                .pollId(POLL_ID)
                .voterId(newVoter)
                .optionId(OPTION_DUP)
                .timestamp(Instant.now())
                .build();

        // Send the same event twice — idempotency must handle this.
        kafkaTemplate.send("vote_cast", POLL_ID.toString(), event);
        kafkaTemplate.send("vote_cast", POLL_ID.toString(), event);

        await().atMost(15, TimeUnit.SECONDS).untilAsserted(() ->
                assertThat(processedEventRepository.existsByEventId(eventId)).isTrue());

        // Should only appear once in processed_events.
        long processedCount = processedEventRepository.findAll().stream()
                .filter(e -> e.getEventId().equals(eventId)).count();
        assertThat(processedCount).isEqualTo(1);

        // Only one outbox row may be created for a single Kafka event.
        long outboxCount = outboxRepository.findAll().stream()
                .filter(e -> e.getEventId().equals(eventId)).count();
        assertThat(outboxCount).isEqualTo(1);

        // The Lua idempotency marker guarantees exactly one increment.
        await().atMost(15, TimeUnit.SECONDS).untilAsserted(() ->
                assertThat(redisCount(POLL_ID, OPTION_DUP)).isEqualTo(1L));
    }

    @Test
    @Order(3)
    void redisCounterIncrementIsIdempotentPerOutboxId() {
        UUID outboxId = UUID.randomUUID();
        UUID pollId = UUID.randomUUID();

        boolean first = redisCounterService.incrementCounterIdempotent(
                outboxId, pollId, "opt-once");
        boolean second = redisCounterService.incrementCounterIdempotent(
                outboxId, pollId, "opt-once");

        assertThat(first).isTrue();
        assertThat(second).isFalse();
        assertThat(redisCount(pollId, "opt-once")).isEqualTo(1L);
    }

    @Test
    @Order(4)
    void duplicateVoteFromAnotherEventIsRecordedProcessedButDoesNotCreateOutbox() {
        UUID eventId = UUID.randomUUID();
        VoteCastEvent duplicateVote = VoteCastEvent.builder()
                .eventId(eventId)
                .pollId(POLL_ID)
                .voterId(VOTER_ID) // same voter as Order(1)
                .optionId("opt-other")
                .timestamp(Instant.now())
                .build();

        kafkaTemplate.send("vote_cast", POLL_ID.toString(), duplicateVote);

        await().atMost(15, TimeUnit.SECONDS).untilAsserted(() ->
                assertThat(processedEventRepository.existsByEventId(eventId)).isTrue());

        assertThat(outboxRepository.findByEventId(eventId)).isEmpty();
        assertThat(redisCount(POLL_ID, OPTION_BLUE)).isEqualTo(1L);
    }

    @Test
    @Order(5)
    void voteOutboxAndProcessedEventRollBackTogetherWhenTransactionFails() {
        UUID pollId = UUID.randomUUID();
        UUID voterId = UUID.randomUUID();
        UUID eventId = UUID.randomUUID();
        VoteCastEvent event = VoteCastEvent.builder()
                .eventId(eventId)
                .pollId(pollId)
                .voterId(voterId)
                .optionId("opt-rollback")
                .timestamp(Instant.now())
                .build();

        TransactionTemplate transactionTemplate = new TransactionTemplate(transactionManager);
        assertThatThrownBy(() -> transactionTemplate.executeWithoutResult(status -> {
            voteProcessingService.processVote(event);
            throw new IllegalStateException("force outer rollback");
        })).isInstanceOf(IllegalStateException.class);

        assertThat(voteRepository.existsByPollIdAndVoterId(pollId, voterId)).isFalse();
        assertThat(outboxRepository.findByEventId(eventId)).isEmpty();
        assertThat(processedEventRepository.existsByEventId(eventId)).isFalse();
    }

    @Test
    @Order(6)
    void concurrentDuplicateEventProcessingCreatesOneVoteAndOneOutbox() throws Exception {
        UUID pollId = UUID.randomUUID();
        UUID voterId = UUID.randomUUID();
        UUID eventId = UUID.randomUUID();
        VoteCastEvent event = VoteCastEvent.builder()
                .eventId(eventId)
                .pollId(pollId)
                .voterId(voterId)
                .optionId("opt-concurrent")
                .timestamp(Instant.now())
                .build();

        CountDownLatch start = new CountDownLatch(1);
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            Future<?> first = pool.submit(() -> processAfterLatch(start, event));
            Future<?> second = pool.submit(() -> processAfterLatch(start, event));
            start.countDown();
            first.get(15, TimeUnit.SECONDS);
            second.get(15, TimeUnit.SECONDS);
        } finally {
            pool.shutdownNow();
        }

        assertThat(voteRepository.existsByPollIdAndVoterId(pollId, voterId)).isTrue();
        assertThat(processedEventRepository.existsByEventId(eventId)).isTrue();
        long outboxCount = outboxRepository.findAll().stream()
                .filter(row -> row.getEventId().equals(eventId))
                .count();
        assertThat(outboxCount).isEqualTo(1);
    }

    @Test
    @Order(7)
    void differentOutboxIdsIncrementSamePollOptionIndependently() {
        UUID pollId = UUID.randomUUID();

        assertThat(redisCounterService.incrementCounterIdempotent(
                UUID.randomUUID(), pollId, "opt-a")).isTrue();
        assertThat(redisCounterService.incrementCounterIdempotent(
                UUID.randomUUID(), pollId, "opt-a")).isTrue();

        assertThat(redisCount(pollId, "opt-a")).isEqualTo(2L);
    }

    @Test
    @Order(8)
    void redisScriptRemovesMarkerWhenCounterIncrementFails() {
        UUID outboxId = UUID.randomUUID();
        UUID pollId = UUID.randomUUID();
        String resultsKey = "poll:" + pollId + ":results";
        String markerKey = "outbox:applied:" + outboxId;

        // Force a realistic runtime error: HINCRBY against a non-hash key.
        redisTemplate.opsForValue().set(resultsKey, "not-a-hash");

        assertThatThrownBy(() -> redisCounterService.incrementCounterIdempotent(
                outboxId, pollId, "opt-partial")).isInstanceOf(RuntimeException.class);
        assertThat(redisTemplate.hasKey(markerKey)).isFalse();

        redisTemplate.delete(resultsKey);

        assertThat(redisCounterService.incrementCounterIdempotent(
                outboxId, pollId, "opt-partial")).isTrue();
        assertThat(redisCount(pollId, "opt-partial")).isEqualTo(1L);
    }

    @Test
    @Order(9)
    void circuitBreakerProtectsActiveIdempotentOperationWithoutFalseSuccess() {
        CircuitBreaker circuitBreaker = circuitBreakerRegistry.circuitBreaker("redis");
        UUID outboxId = UUID.randomUUID();
        UUID pollId = UUID.randomUUID();

        circuitBreaker.reset();
        circuitBreaker.transitionToOpenState();
        try {
            assertThatThrownBy(() -> redisCounterService.incrementCounterIdempotent(
                    outboxId, pollId, "opt-breaker"))
                    .isInstanceOf(CallNotPermittedException.class);
        } finally {
            circuitBreaker.reset();
        }

        // After the circuit closes again, the same outbox id is safe and applies once.
        assertThat(redisCounterService.incrementCounterIdempotent(
                outboxId, pollId, "opt-breaker")).isTrue();
        assertThat(redisCount(pollId, "opt-breaker")).isEqualTo(1L);
    }

    @Test
    @Order(10)
    void incrementIsRecognizedEvenWhenUnderlyingCounterValueIsNonPositive() {
        UUID outboxId = UUID.randomUUID();
        UUID pollId = UUID.randomUUID();
        String resultsKey = "poll:" + pollId + ":results";

        redisTemplate.opsForHash().put(resultsKey, "opt-negative", "-5");

        assertThat(redisCounterService.incrementCounterIdempotent(
                outboxId, pollId, "opt-negative")).isTrue();
        assertThat(redisCount(pollId, "opt-negative")).isEqualTo(-4L);
    }

    @Test
    @Order(11)
    void scenarioD_temporaryRedisFailureRetriesAndAppliesExactlyOnce() throws Exception {
        UUID pollId = UUID.randomUUID();
        String optionId = "opt-retry";
        int originalMaxRetries = outboxRelayProperties.getMaxRetries();
        outboxRelayProperties.setMaxRetries(50);

        OutboxEvent outbox = outboxRepository.save(OutboxEvent.builder()
                .eventId(UUID.randomUUID())
                .eventType(OutboxRelay.VOTE_COUNTER_EVENT_TYPE)
                .payload("{\"pollId\":\"" + pollId + "\",\"optionId\":\"" + optionId + "\"}")
                .status(OutboxEvent.Status.PENDING)
                .retryCount(0)
                .nextRetryAt(Instant.now())
                .build());

        Instant failureWindowStart = Instant.now();
        pauseRedis();
        try {
            await().atMost(20, TimeUnit.SECONDS).untilAsserted(() -> {
                assertThat(statusOf(outbox.getId())).isEqualTo("PENDING");
                assertThat(retryCountOf(outbox.getId())).isGreaterThanOrEqualTo(1);
                Instant nextRetryAt = nextRetryAtOf(outbox.getId());
                assertThat(nextRetryAt).isAfter(failureWindowStart);
            });
            assertThat(statusOf(outbox.getId())).isNotEqualTo("DONE");
        } finally {
            unpauseRedis();
        }

        circuitBreakerRegistry.circuitBreaker("redis").reset();
        try {
            await().atMost(30, TimeUnit.SECONDS).untilAsserted(() ->
                    assertThat(statusOf(outbox.getId())).isEqualTo("DONE"));
            assertThat(redisCount(pollId, optionId)).isEqualTo(1L);

            // Scenario E: replaying the same outbox row is a Redis no-op.
            jdbcTemplate.update("""
                    UPDATE outbox_events
                       SET status = 'PENDING',
                           claim_token = NULL,
                           claimed_at = NULL,
                           next_retry_at = NOW()
                     WHERE id = ?
                    """, outbox.getId());

            await().atMost(20, TimeUnit.SECONDS).untilAsserted(() ->
                    assertThat(statusOf(outbox.getId())).isEqualTo("DONE"));
            assertThat(redisCount(pollId, optionId)).isEqualTo(1L);
            assertThat(redisTemplate.hasKey("outbox:applied:" + outbox.getId())).isTrue();
        } finally {
            outboxRelayProperties.setMaxRetries(originalMaxRetries);
        }
    }

    @Test
    @Order(12)
    void scenarioF_staleClaimsRecoverAndExhaustedRowsRemainFailed() {
        boolean originalEnabled = outboxRelayProperties.isEnabled();
        int maxRetries = outboxRelayProperties.getMaxRetries();
        outboxRelayProperties.setEnabled(false);
        try {
            UUID recoverableId = insertStaleOutbox(0);
            UUID exhaustedId = insertStaleOutbox(maxRetries - 1);

            List<StaleRecoveryResult> recovered =
                    outboxRelayService.recoverStaleClaims(Instant.now());

            assertThat(recovered).extracting(StaleRecoveryResult::id)
                    .contains(recoverableId, exhaustedId);

            assertThat(statusOf(recoverableId)).isEqualTo("PENDING");
            assertThat(retryCountOf(recoverableId)).isEqualTo(1);
            assertThat(claimTokenOf(recoverableId)).isNull();

            assertThat(statusOf(exhaustedId)).isEqualTo("FAILED");
            assertThat(retryCountOf(exhaustedId)).isEqualTo(maxRetries);
            assertThat(claimTokenOf(exhaustedId)).isNull();
            assertThat(outboxRepository.findById(exhaustedId)).isPresent();
        } finally {
            outboxRelayProperties.setEnabled(originalEnabled);
        }
    }

    @Test
    @Order(13)
    void malformedJsonIsPublishedToDltWithOriginalPayload() throws Exception {
        String key = "malformed-" + UUID.randomUUID();
        byte[] rawPayload = "{\"eventId\":\"not-valid-json"
                .getBytes(StandardCharsets.UTF_8);

        try (KafkaProducer<String, byte[]> producer = new KafkaProducer<>(Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers(),
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class))) {

            producer.send(new ProducerRecord<>("vote_cast", key, rawPayload))
                    .get(10, TimeUnit.SECONDS);
        }

        await().atMost(30, TimeUnit.SECONDS).untilAsserted(() -> {
            try (KafkaConsumer<String, byte[]> consumer = new KafkaConsumer<>(Map.of(
                    ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers(),
                    ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                    ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class))) {

                var partitionInfos = consumer.partitionsFor("vote_cast.DLT", Duration.ofSeconds(2));
                assertThat(partitionInfos).isNotNull();

                List<TopicPartition> partitions = partitionInfos.stream()
                        .map(info -> new TopicPartition(info.topic(), info.partition()))
                        .toList();
                assertThat(partitions).isNotEmpty();

                consumer.assign(partitions);
                consumer.seekToBeginning(partitions);

                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                while (System.nanoTime() < deadline) {
                    ConsumerRecords<String, byte[]> records = consumer.poll(Duration.ofMillis(500));
                    for (ConsumerRecord<String, byte[]> record : records) {
                        if (key.equals(record.key())) {
                            assertThat(record.value()).isEqualTo(rawPayload);
                            return;
                        }
                    }
                }
                throw new AssertionError("Malformed record was not found in vote_cast.DLT");
            }
        });
    }

    private UUID insertStaleOutbox(int retryCount) {
        UUID id = UUID.randomUUID();
        UUID pollId = UUID.randomUUID();
        Instant now = Instant.now();
        String payload = "{\"pollId\":\"" + pollId + "\",\"optionId\":\"opt-stale\"}";

        jdbcTemplate.update("""
                INSERT INTO outbox_events
                    (id, event_id, event_type, payload, status, retry_count,
                     created_at, next_retry_at, claimed_at, claim_token)
                VALUES (?, ?, ?, ?, 'PROCESSING', ?, NOW(), ?, ?, ?)
                """,
                id,
                UUID.randomUUID(),
                OutboxRelay.VOTE_COUNTER_EVENT_TYPE,
                payload,
                retryCount,
                Timestamp.from(now),
                Timestamp.from(now.minusSeconds(600)),
                UUID.randomUUID());
        return id;
    }

    private String statusOf(UUID outboxId) {
        return jdbcTemplate.queryForObject(
                "SELECT status FROM outbox_events WHERE id = ?", String.class, outboxId);
    }

    private int retryCountOf(UUID outboxId) {
        Integer retryCount = jdbcTemplate.queryForObject(
                "SELECT retry_count FROM outbox_events WHERE id = ?", Integer.class, outboxId);
        return retryCount == null ? 0 : retryCount;
    }

    private Instant nextRetryAtOf(UUID outboxId) {
        Timestamp nextRetryAt = jdbcTemplate.queryForObject(
                "SELECT next_retry_at FROM outbox_events WHERE id = ?", Timestamp.class, outboxId);
        return nextRetryAt.toInstant();
    }

    private UUID claimTokenOf(UUID outboxId) {
        return jdbcTemplate.queryForObject(
                "SELECT claim_token FROM outbox_events WHERE id = ?", UUID.class, outboxId);
    }

    private void pauseRedis() {
        DockerClientFactory.instance().client()
                .pauseContainerCmd(redis.getContainerId())
                .exec();
    }

    private void unpauseRedis() {
        DockerClientFactory.instance().client()
                .unpauseContainerCmd(redis.getContainerId())
                .exec();
    }

    private void processAfterLatch(CountDownLatch start, VoteCastEvent event) {
        try {
            start.await(5, TimeUnit.SECONDS);
            voteProcessingService.processVote(event);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted while waiting to process event", e);
        }
    }

    private long redisCount(UUID pollId, String optionId) {
        Object value = redisTemplate.opsForHash()
                .get("poll:" + pollId + ":results", optionId);
        return value == null ? 0L : Long.parseLong(value.toString());
    }
}
