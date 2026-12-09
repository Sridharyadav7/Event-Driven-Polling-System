package com.polling.integration;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.polling.dto.*;
import com.polling.entity.PollOutboxEvent;
import com.polling.event.VoteCastEvent;
import com.polling.outbox.ClaimedPollOutboxEvent;
import com.polling.outbox.PollOutboxRelay;
import com.polling.outbox.PollOutboxRelayProperties;
import com.polling.outbox.PollOutboxRelayService;
import com.polling.outbox.StalePollOutboxRecovery;
import com.polling.repository.PollOutboxRepository;
import com.polling.repository.VoteAcceptanceRepository;
import com.polling.service.PollService;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.*;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

/**
 * Full integration test running against real PostgreSQL, Kafka, and Redis.
 * Testcontainers spins up Docker containers for the test suite.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@AutoConfigureMockMvc
@Testcontainers
@ActiveProfiles("test")
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class PollApiIntegrationTest {

    @Container
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:15-alpine")
            .withDatabaseName("testdb")
            .withUsername("testuser")
            .withPassword("testpass");

    @Container
    static KafkaContainer kafka = new KafkaContainer(
            DockerImageName.parse("confluentinc/cp-kafka:7.6.0"));

    @Container
    @SuppressWarnings("resource")
    static GenericContainer<?> redis = new GenericContainer<>("redis:7-alpine")
            .withExposedPorts(6379);

    @DynamicPropertySource
    static void configureProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", postgres::getJdbcUrl);
        registry.add("spring.datasource.username", postgres::getUsername);
        registry.add("spring.datasource.password", postgres::getPassword);
        registry.add("spring.kafka.bootstrap-servers", kafka::getBootstrapServers);
        registry.add("spring.data.redis.host", redis::getHost);
        registry.add("spring.data.redis.port", () -> redis.getMappedPort(6379));
        registry.add("app.jwt.secret", () -> "TestSecretKeyLongEnoughForHS256AlgorithmRequirement1");
    }

    @Autowired MockMvc mockMvc;
    @Autowired ObjectMapper objectMapper;
    @Autowired VoteAcceptanceRepository voteAcceptanceRepository;
    @Autowired PollOutboxRepository pollOutboxRepository;
    @Autowired PollOutboxRelay pollOutboxRelay;
    @Autowired PollOutboxRelayService pollOutboxRelayService;
    @Autowired PollOutboxRelayProperties pollOutboxRelayProperties;
    @Autowired PollService pollService;
    @Autowired PlatformTransactionManager transactionManager;
    @Autowired JdbcTemplate jdbcTemplate;

    // State shared across ordered tests
    static String jwt;
    static UUID userId;
    static String pollId;
    static String optionId;
    static UUID firstVoteEventId;

    @Test
    @Order(1)
    void register_returnsJwt() throws Exception {
        RegisterRequest req = new RegisterRequest();
        req.setName("Test User");
        req.setEmail("testuser@integration.com");
        req.setPassword("password123");

        MvcResult result = mockMvc.perform(post("/api/auth/register")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(req)))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.token").isNotEmpty())
                .andReturn();

        AuthResponse auth = objectMapper.readValue(result.getResponse().getContentAsString(), AuthResponse.class);
        jwt = auth.getToken();
        userId = auth.getUserId();
        assertThat(jwt).isNotBlank();
        assertThat(userId).isNotNull();
    }

    @Test
    @Order(2)
    void register_duplicateEmail_returns409() throws Exception {
        RegisterRequest req = new RegisterRequest();
        req.setName("Dup");
        req.setEmail("testuser@integration.com");
        req.setPassword("password123");

        mockMvc.perform(post("/api/auth/register")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(req)))
                .andExpect(status().isConflict());
    }

    @Test
    @Order(3)
    void createPoll_authenticated_success() throws Exception {
        CreatePollRequest req = new CreatePollRequest();
        req.setQuestion("Integration test poll?");
        req.setOptions(List.of("Yes", "No", "Maybe"));
        req.setEndTime(Instant.now().plus(1, ChronoUnit.HOURS));

        MvcResult result = mockMvc.perform(post("/api/polls")
                        .header("Authorization", "Bearer " + jwt)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(req)))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.pollId").isNotEmpty())
                .andExpect(jsonPath("$.options.length()").value(3))
                .andReturn();

        PollResponse poll = objectMapper.readValue(result.getResponse().getContentAsString(), PollResponse.class);
        pollId = poll.getPollId().toString();
        optionId = poll.getOptions().get(0).getOptionId();
        assertThat(pollId).isNotBlank();
    }

    @Test
    @Order(4)
    void createPoll_unauthenticated_returns401() throws Exception {
        CreatePollRequest req = new CreatePollRequest();
        req.setQuestion("Q?");
        req.setOptions(List.of("A", "B"));
        req.setEndTime(Instant.now().plus(1, ChronoUnit.HOURS));

        mockMvc.perform(post("/api/polls")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(req)))
                .andExpect(status().isUnauthorized());
    }

    @Test
    @Order(5)
    void listPolls_public_success() throws Exception {
        mockMvc.perform(get("/api/polls?page=0&size=20"))
                .andExpect(status().isOk())
                // Spring's Page response has a "content" array
                .andExpect(jsonPath("$.content").isArray())
                .andExpect(jsonPath("$.content.length()").value(org.hamcrest.Matchers.greaterThanOrEqualTo(1)));
    }

    @Test
    @Order(6)
    void getPoll_public_success() throws Exception {
        mockMvc.perform(get("/api/polls/" + pollId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.pollId").value(pollId));
    }

    @Test
    @Order(7)
    void castVote_success_persistsAcceptanceAndOutboxAtomically() throws Exception {
        VoteRequest req = new VoteRequest();
        req.setOptionId(optionId);

        mockMvc.perform(post("/api/polls/" + pollId + "/vote")
                        .header("Authorization", "Bearer " + jwt)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(req)))
                .andExpect(status().isOk());

        UUID pollUuid = UUID.fromString(pollId);
        assertThat(voteAcceptanceRepository.existsByPollIdAndVoterId(pollUuid, userId)).isTrue();
        assertThat(pollOutboxRepository.countByAggregateId(pollUuid)).isEqualTo(1);

        PollOutboxEvent outbox = pollOutboxRepository.findAll().stream()
                .filter(row -> row.getAggregateId().equals(pollUuid))
                .findFirst()
                .orElseThrow();
        assertThat(outbox.getStatus()).isEqualTo(PollOutboxEvent.Status.PENDING);
        firstVoteEventId = outbox.getEventId();
    }

    @Test
    @Order(8)
    void castVote_duplicateRequest_returns409WithoutNewOutbox() throws Exception {
        long outboxCountBefore = pollOutboxRepository.countByAggregateId(UUID.fromString(pollId));

        VoteRequest req = new VoteRequest();
        req.setOptionId(optionId);

        mockMvc.perform(post("/api/polls/" + pollId + "/vote")
                        .header("Authorization", "Bearer " + jwt)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(req)))
                .andExpect(status().isConflict());

        assertThat(pollOutboxRepository.countByAggregateId(UUID.fromString(pollId)))
                .isEqualTo(outboxCountBefore);
    }

    @Test
    @Order(9)
    void castVote_invalidOption_returns400() throws Exception {
        // Register a second user to avoid "already voted" masking the invalid option error
        RegisterRequest reg = new RegisterRequest();
        reg.setName("User2");
        reg.setEmail("user2@integration.com");
        reg.setPassword("password123");
        MvcResult regResult = mockMvc.perform(post("/api/auth/register")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(reg)))
                .andExpect(status().isCreated())
                .andReturn();
        String jwt2 = objectMapper.readValue(regResult.getResponse().getContentAsString(), AuthResponse.class).getToken();

        VoteRequest req = new VoteRequest();
        req.setOptionId("not-a-real-option-id");

        mockMvc.perform(post("/api/polls/" + pollId + "/vote")
                        .header("Authorization", "Bearer " + jwt2)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(req)))
                .andExpect(status().isBadRequest());
    }

    @Test
    @Order(10)
    void actuatorHealth_isUp() throws Exception {
        mockMvc.perform(get("/actuator/health"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("UP"));
    }

    @Test
    @Order(11)
    void actuatorPrometheus_isAccessible() throws Exception {
        mockMvc.perform(get("/actuator/prometheus"))
                .andExpect(status().isOk())
                .andExpect(content().string(org.hamcrest.Matchers.containsString("jvm_")));
    }

    @Test
    @Order(12)
    void openApiDocs_exposeJwtBearerSchemeAndOnlyProtectAuthenticatedEndpoints() throws Exception {
        mockMvc.perform(get("/v3/api-docs"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.components.securitySchemes.bearerAuth.type").value("http"))
                .andExpect(jsonPath("$.components.securitySchemes.bearerAuth.scheme").value("bearer"))
                .andExpect(jsonPath("$.components.securitySchemes.bearerAuth.bearerFormat").value("JWT"))
                .andExpect(jsonPath("$.paths['/api/polls'].post.security[0].bearerAuth").exists())
                .andExpect(jsonPath("$.paths['/api/polls/{pollId}/vote'].post.security[0].bearerAuth").exists())
                .andExpect(jsonPath("$.paths['/api/polls'].get.security").doesNotExist())
                .andExpect(jsonPath("$.paths['/api/polls/{pollId}'].get.security").doesNotExist())
                .andExpect(jsonPath("$.paths['/api/auth/login'].post.security").doesNotExist())
                .andExpect(jsonPath("$.paths['/api/auth/register'].post.security").doesNotExist());
    }

    @Test
    @Order(13)
    void swaggerUi_isPubliclyAccessible() throws Exception {
        mockMvc.perform(get("/swagger-ui/index.html"))
                .andExpect(status().isOk());
    }

    @Test
    @Order(14)
    void databaseRollbackPreventsAcceptanceAndOutboxPersistence() throws Exception {
        AuthResponse voter = registerUser("rollback-" + UUID.randomUUID() + "@test.com");
        PollInfo poll = createPollForTest(jwt, "Rollback poll");

        VoteRequest req = new VoteRequest();
        req.setOptionId(poll.optionIds().get(0));

        TransactionTemplate transactionTemplate = new TransactionTemplate(transactionManager);
        assertThatThrownBy(() -> transactionTemplate.executeWithoutResult(status -> {
            pollService.castVote(poll.pollId(), voter.getUserId(), req);
            throw new IllegalStateException("force rollback");
        })).isInstanceOf(IllegalStateException.class);

        assertThat(voteAcceptanceRepository.findByPollIdAndVoterId(
                poll.pollId(), voter.getUserId())).isEmpty();
        assertThat(pollOutboxRepository.countByAggregateId(poll.pollId())).isZero();
    }

    @Test
    @Order(15)
    void outboxRelayPublishesPendingEventAndMarksPublished() throws Exception {
        AuthResponse voter = registerUser("publish-" + UUID.randomUUID() + "@test.com");
        PollInfo poll = createPollForTest(jwt, "Outbox publication poll");

        castVoteViaApi(voter.getToken(), poll.pollId(), poll.optionIds().get(0));

        PollOutboxEvent outbox = findByAggregate(poll.pollId());
        assertThat(outbox.getStatus()).isEqualTo(PollOutboxEvent.Status.PENDING);

        relayOnce();

        PollOutboxEvent published = pollOutboxRepository.findById(outbox.getId()).orElseThrow();
        assertThat(published.getStatus()).isEqualTo(PollOutboxEvent.Status.PUBLISHED);
        assertThat(published.getPublishedAt()).isNotNull();

        VoteCastEvent event = awaitKafkaEvent(outbox.getEventId());
        assertThat(event.getPollId()).isEqualTo(poll.pollId());
        assertThat(event.getVoterId()).isEqualTo(voter.getUserId());
        assertThat(event.getOptionId()).isEqualTo(poll.optionIds().get(0));
    }

    @Test
    @Order(16)
    void staleProcessingClaimIsRecoveredAsPendingWithRetryCount() throws Exception {
        VoteCastEvent event = sampleEvent(UUID.randomUUID());
        PollOutboxEvent stale = pollOutboxRepository.saveAndFlush(PollOutboxEvent.builder()
                .eventId(event.getEventId())
                .eventType(PollOutboxEvent.VOTE_CAST_EVENT_TYPE)
                .aggregateId(event.getPollId())
                .payload(objectMapper.writeValueAsString(event))
                .status(PollOutboxEvent.Status.PROCESSING)
                .retryCount(0)
                .nextRetryAt(Instant.now())
                .claimedAt(Instant.now().minusSeconds(600))
                .claimToken(UUID.randomUUID())
                .build());

        List<StalePollOutboxRecovery> recovered =
                pollOutboxRelayService.recoverStaleClaims(Instant.now());

        assertThat(recovered).extracting(StalePollOutboxRecovery::id)
                .contains(stale.getId());
        PollOutboxEvent reloaded = pollOutboxRepository.findById(stale.getId()).orElseThrow();
        assertThat(reloaded.getStatus()).isEqualTo(PollOutboxEvent.Status.PENDING);
        assertThat(reloaded.getRetryCount()).isEqualTo(1);
        assertThat(reloaded.getClaimToken()).isNull();
        assertThat(reloaded.getClaimedAt()).isNull();
    }

    @Test
    @Order(17)
    void pendingOutboxEventSurvivesRestartAndIsPublished() throws Exception {
        VoteCastEvent event = sampleEvent(UUID.randomUUID());
        PollOutboxEvent pending = pollOutboxRepository.saveAndFlush(PollOutboxEvent.builder()
                .eventId(event.getEventId())
                .eventType(PollOutboxEvent.VOTE_CAST_EVENT_TYPE)
                .aggregateId(event.getPollId())
                .payload(objectMapper.writeValueAsString(event))
                .status(PollOutboxEvent.Status.PENDING)
                .retryCount(0)
                .nextRetryAt(Instant.now().minusSeconds(60))
                .build());

        relayOnce();

        PollOutboxEvent published = pollOutboxRepository.findById(pending.getId()).orElseThrow();
        assertThat(published.getStatus()).isEqualTo(PollOutboxEvent.Status.PUBLISHED);
        VoteCastEvent observed = awaitKafkaEvent(event.getEventId());
        assertThat(observed.getEventId()).isEqualTo(event.getEventId());
    }

    @Test
    @Order(18)
    void concurrentRelayWorkersClaimDisjointRows() throws Exception {
        jdbcTemplate.update("DELETE FROM poll_outbox_events");

        VoteCastEvent first = sampleEvent(UUID.randomUUID());
        VoteCastEvent second = sampleEvent(UUID.randomUUID());
        PollOutboxEvent firstRow = pollOutboxRepository.saveAndFlush(pending(first));
        PollOutboxEvent secondRow = pollOutboxRepository.saveAndFlush(pending(second));

        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            Future<List<ClaimedPollOutboxEvent>> firstClaim = pool.submit(
                    () -> pollOutboxRelayService.claimBatch(UUID.randomUUID()));
            Future<List<ClaimedPollOutboxEvent>> secondClaim = pool.submit(
                    () -> pollOutboxRelayService.claimBatch(UUID.randomUUID()));

            List<UUID> claimedIds = new ArrayList<>();
            firstClaim.get(10, TimeUnit.SECONDS).forEach(row -> claimedIds.add(row.id()));
            secondClaim.get(10, TimeUnit.SECONDS).forEach(row -> claimedIds.add(row.id()));

            assertThat(claimedIds)
                    .contains(firstRow.getId(), secondRow.getId())
                    .doesNotHaveDuplicates();
        } finally {
            pool.shutdownNow();
        }
    }

    private PollOutboxEvent pending(VoteCastEvent event) throws Exception {
        return PollOutboxEvent.builder()
                .eventId(event.getEventId())
                .eventType(PollOutboxEvent.VOTE_CAST_EVENT_TYPE)
                .aggregateId(event.getPollId())
                .payload(objectMapper.writeValueAsString(event))
                .status(PollOutboxEvent.Status.PENDING)
                .retryCount(0)
                .nextRetryAt(Instant.now().minusSeconds(60))
                .build();
    }

    private VoteCastEvent sampleEvent(UUID pollId) {
        return VoteCastEvent.builder()
                .eventId(UUID.randomUUID())
                .pollId(pollId)
                .voterId(UUID.randomUUID())
                .optionId("opt-test")
                .timestamp(Instant.now())
                .build();
    }

    private AuthResponse registerUser(String email) throws Exception {
        RegisterRequest req = new RegisterRequest();
        req.setName("Outbox User");
        req.setEmail(email);
        req.setPassword("password123");

        MvcResult result = mockMvc.perform(post("/api/auth/register")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(req)))
                .andExpect(status().isCreated())
                .andReturn();
        return objectMapper.readValue(
                result.getResponse().getContentAsString(), AuthResponse.class);
    }

    private PollInfo createPollForTest(String token, String question) throws Exception {
        CreatePollRequest req = new CreatePollRequest();
        req.setQuestion(question);
        req.setOptions(List.of("A", "B", "C"));
        req.setEndTime(Instant.now().plus(1, ChronoUnit.HOURS));

        MvcResult result = mockMvc.perform(post("/api/polls")
                        .header("Authorization", "Bearer " + token)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(req)))
                .andExpect(status().isCreated())
                .andReturn();

        PollResponse poll = objectMapper.readValue(
                result.getResponse().getContentAsString(), PollResponse.class);
        return new PollInfo(poll.getPollId(),
                poll.getOptions().stream().map(PollResponse.OptionDto::getOptionId).toList());
    }

    private void castVoteViaApi(String token, UUID pollId, String optionId) throws Exception {
        VoteRequest req = new VoteRequest();
        req.setOptionId(optionId);
        mockMvc.perform(post("/api/polls/" + pollId + "/vote")
                        .header("Authorization", "Bearer " + token)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(req)))
                .andExpect(status().isOk());
    }

    private PollOutboxEvent findByAggregate(UUID pollId) {
        return pollOutboxRepository.findAll().stream()
                .filter(row -> row.getAggregateId().equals(pollId))
                .findFirst()
                .orElseThrow();
    }

    private void relayOnce() {
        boolean original = pollOutboxRelayProperties.isEnabled();
        pollOutboxRelayProperties.setEnabled(true);
        try {
            pollOutboxRelay.relayOnce();
        } finally {
            pollOutboxRelayProperties.setEnabled(original);
        }
    }

    private VoteCastEvent awaitKafkaEvent(UUID eventId) throws Exception {
        try (KafkaConsumer<String, byte[]> consumer = new KafkaConsumer<>(Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers(),
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class))) {

            List<TopicPartition> partitions = consumer
                    .partitionsFor("vote_cast", Duration.ofSeconds(2))
                    .stream()
                    .map(info -> new TopicPartition(info.topic(), info.partition()))
                    .toList();
            consumer.assign(partitions);
            consumer.seekToBeginning(partitions);

            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            while (System.nanoTime() < deadline) {
                ConsumerRecords<String, byte[]> records = consumer.poll(Duration.ofMillis(500));
                for (ConsumerRecord<String, byte[]> record : records) {
                    VoteCastEvent event = objectMapper.readValue(
                            record.value(), VoteCastEvent.class);
                    if (eventId.equals(event.getEventId())) {
                        return event;
                    }
                }
            }
        }
        throw new AssertionError("VoteCastEvent " + eventId + " was not published to vote_cast");
    }

    private record PollInfo(UUID pollId, List<String> optionIds) {
    }
}
