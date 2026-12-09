package com.voteprocessor.integration;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.polling.PollServiceApplication;
import com.polling.dto.AuthResponse;
import com.polling.dto.CreatePollRequest;
import com.polling.dto.PollResponse;
import com.polling.dto.RegisterRequest;
import com.polling.dto.VoteRequest;
import com.voteprocessor.VoteProcessorApplication;
import com.voteprocessor.entity.OutboxEvent;
import com.voteprocessor.event.VoteCastEvent;
import com.voteprocessor.repository.OutboxRepository;
import com.voteprocessor.repository.ProcessedEventRepository;
import com.voteprocessor.repository.VoteRepository;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.*;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.web.servlet.context.ServletWebServerApplicationContext;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.serializer.JsonDeserializer;
import org.springframework.web.client.RestTemplate;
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
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Cross-service end-to-end tests:
 * Poll Service HTTP API -> Kafka -> Vote Processor -> PostgreSQL -> outbox relay -> Redis.
 */
@Testcontainers
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class FullVotingWorkflowE2ETest {

    @Container
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:15-alpine")
            .withDatabaseName("e2edb")
            .withUsername("e2euser")
            .withPassword("e2epass");

    @Container
    static KafkaContainer kafka = new KafkaContainer(
            DockerImageName.parse("confluentinc/cp-kafka:7.6.0"))
            .withStartupTimeout(Duration.ofMinutes(3));

    @Container
    @SuppressWarnings("resource")
    static GenericContainer<?> redis = new GenericContainer<>("redis:7-alpine")
            .withExposedPorts(6379);

    static ConfigurableApplicationContext pollContext;
    static ConfigurableApplicationContext voteContext;
    static String baseUrl;
    static RestTemplate rest;
    static ObjectMapper objectMapper;

    static VoteRepository voteRepository;
    static ProcessedEventRepository processedEventRepository;
    static OutboxRepository outboxRepository;
    static JdbcTemplate jdbcTemplate;
    @SuppressWarnings("rawtypes")
    static KafkaTemplate kafkaTemplate;

    @BeforeAll
    @SuppressWarnings("unchecked")
    static void startApplications() {
        Map<String, Object> common = new HashMap<>();
        common.put("spring.datasource.url", postgres.getJdbcUrl());
        common.put("spring.datasource.username", postgres.getUsername());
        common.put("spring.datasource.password", postgres.getPassword());
        common.put("spring.kafka.bootstrap-servers", kafka.getBootstrapServers());
        common.put("spring.data.redis.host", redis.getHost());
        common.put("spring.data.redis.port", redis.getMappedPort(6379));

        Map<String, Object> pollProperties = new HashMap<>(common);
        pollProperties.put("server.port", "0");
        pollProperties.put("app.jwt.secret",
                "E2ETestSecretKeyLongEnoughForHS256AlgorithmRequirement123");
        pollProperties.put("app.poll.close-check-interval-ms", "999999999");
        pollProperties.put("management.endpoints.web.exposure.include", "health");
        pollProperties.put("spring.flyway.locations", "classpath:db/poll-e2e-migration");
        pollProperties.put("spring.flyway.table", "flyway_schema_history_poll");

        pollContext = new SpringApplicationBuilder(PollServiceApplication.class)
                .web(WebApplicationType.SERVLET)
                .run(toArgs(pollProperties));

        int port = ((ServletWebServerApplicationContext) pollContext)
                .getWebServer()
                .getPort();
        baseUrl = "http://localhost:" + port;

        Map<String, Object> voteProperties = new HashMap<>(common);
        voteProperties.put("spring.kafka.consumer.group-id",
                "vote-processor-e2e-" + UUID.randomUUID());
        voteProperties.put("outbox.relay.poll-interval-ms", "200");
        voteProperties.put("outbox.relay.base-backoff-ms", "200");
        voteProperties.put("outbox.relay.max-backoff-ms", "1000");
        voteProperties.put("outbox.relay.max-retries", "20");
        voteProperties.put("spring.flyway.locations", "classpath:db/vote-e2e-migration");
        voteProperties.put("spring.flyway.table", "flyway_schema_history_vp");

        voteContext = new SpringApplicationBuilder(VoteProcessorApplication.class)
                .web(WebApplicationType.NONE)
                .run(toArgs(voteProperties));

        rest = new RestTemplate();
        objectMapper = new ObjectMapper();
        voteRepository = voteContext.getBean(VoteRepository.class);
        processedEventRepository = voteContext.getBean(ProcessedEventRepository.class);
        outboxRepository = voteContext.getBean(OutboxRepository.class);
        jdbcTemplate = voteContext.getBean(JdbcTemplate.class);
        kafkaTemplate = pollContext.getBean(KafkaTemplate.class);
    }

    @AfterAll
    static void stopApplications() {
        if (voteContext != null) {
            voteContext.close();
        }
        if (pollContext != null) {
            pollContext.close();
        }
    }

    private static String[] toArgs(Map<String, Object> properties) {
        return properties.entrySet().stream()
                .map(entry -> "--" + entry.getKey() + "=" + entry.getValue())
                .toArray(String[]::new);
    }

    @Test
    @Order(1)
    void scenarioA_successfulVotingWorkflowEndToEnd() {
        AuthResponse auth = register("scenario-a-" + UUID.randomUUID() + "@test.com");
        PollInfo poll = createPoll(auth.getToken(), "Scenario A poll");

        KafkaConsumer<String, VoteCastEvent> observer = newObserver();
        try {
            castVote(auth.getToken(), poll.pollId(), poll.options().get(0));

            VoteCastEvent event = awaitPublishedEvent(observer, poll.pollId());

            await().atMost(20, TimeUnit.SECONDS).untilAsserted(() -> {
                assertThat(voteRepository.existsByPollIdAndVoterId(
                        poll.pollId(), auth.getUserId())).isTrue();
                assertThat(processedEventRepository.existsByEventId(event.getEventId())).isTrue();

                OutboxEvent outbox = outboxRepository.findByEventId(event.getEventId())
                        .orElseThrow();
                assertThat(outbox.getStatus()).isEqualTo(OutboxEvent.Status.DONE);
            });

            await().atMost(20, TimeUnit.SECONDS).untilAsserted(() ->
                    assertThat(redisCount(poll.pollId(), poll.options().get(0))).isEqualTo(1L));
        } finally {
            observer.close();
        }
    }

    @Test
    @Order(2)
    void scenarioB_duplicateKafkaEventIsProcessedOnce() throws Exception {
        AuthResponse auth = register("scenario-b-" + UUID.randomUUID() + "@test.com");
        PollInfo poll = createPoll(auth.getToken(), "Scenario B poll");

        UUID eventId = UUID.randomUUID();
        com.polling.event.VoteCastEvent event = com.polling.event.VoteCastEvent.builder()
                .eventId(eventId)
                .pollId(poll.pollId())
                .voterId(auth.getUserId())
                .optionId(poll.options().get(1))
                .timestamp(Instant.now())
                .build();

        kafkaTemplate.send("vote_cast", poll.pollId().toString(), event).get(10, TimeUnit.SECONDS);
        kafkaTemplate.send("vote_cast", poll.pollId().toString(), event).get(10, TimeUnit.SECONDS);

        await().atMost(20, TimeUnit.SECONDS).untilAsserted(() -> {
            assertThat(processedEventRepository.existsByEventId(eventId)).isTrue();
            OutboxEvent outbox = outboxRepository.findByEventId(eventId).orElseThrow();
            assertThat(outbox.getStatus()).isEqualTo(OutboxEvent.Status.DONE);
        });

        assertThat(voteCount(poll.pollId())).isEqualTo(1);
        assertThat(outboxRepository.findAll().stream()
                .filter(row -> row.getEventId().equals(eventId)))
                .hasSize(1);

        await().atMost(20, TimeUnit.SECONDS).untilAsserted(() ->
                assertThat(redisCount(poll.pollId(), poll.options().get(1))).isEqualTo(1L));
    }

    @Test
    @Order(3)
    void scenarioC_multipleConcurrentVotesMatchBetweenDatabaseAndRedis() throws Exception {
        int voterCount = 6;
        List<AuthResponse> users = new ArrayList<>();
        for (int i = 0; i < voterCount; i++) {
            users.add(register("scenario-c-" + i + "-" + UUID.randomUUID() + "@test.com"));
        }
        PollInfo poll = createPoll(users.get(0).getToken(), "Scenario C poll");

        CountDownLatch start = new CountDownLatch(1);
        ExecutorService pool = Executors.newFixedThreadPool(voterCount);
        try {
            List<Future<?>> futures = new ArrayList<>();
            for (int i = 0; i < users.size(); i++) {
                String optionId = poll.options().get(i % poll.options().size());
                AuthResponse user = users.get(i);
                futures.add(pool.submit(() -> {
                    start.await(5, TimeUnit.SECONDS);
                    castVote(user.getToken(), poll.pollId(), optionId);
                    return null;
                }));
            }
            start.countDown();
            for (Future<?> future : futures) {
                future.get(20, TimeUnit.SECONDS);
            }
        } finally {
            pool.shutdownNow();
        }

        await().atMost(30, TimeUnit.SECONDS).untilAsserted(() ->
                assertThat(voteCount(poll.pollId())).isEqualTo(voterCount));

        await().atMost(30, TimeUnit.SECONDS).untilAsserted(() ->
                assertThat(jdbcTemplate.queryForObject(
                        "SELECT COUNT(*) FROM outbox_events WHERE payload LIKE ? AND status <> 'DONE'",
                        Integer.class, "%" + poll.pollId() + "%")).isZero());

        Map<String, Long> databaseCounts = databaseCounts(poll.pollId());

        for (String optionId : poll.options()) {
            long expected = databaseCounts.getOrDefault(optionId, 0L);
            await().atMost(20, TimeUnit.SECONDS).untilAsserted(() ->
                    assertThat(redisCount(poll.pollId(), optionId)).isEqualTo(expected));
        }
    }

    private AuthResponse register(String email) {
        RegisterRequest request = new RegisterRequest();
        request.setName("E2E User");
        request.setEmail(email);
        request.setPassword("password123");

        ResponseEntity<AuthResponse> response = rest.postForEntity(
                baseUrl + "/api/auth/register", jsonEntity(request, null), AuthResponse.class);
        assertThat(response.getStatusCode().value()).isEqualTo(201);
        assertThat(response.getBody()).isNotNull();
        return response.getBody();
    }

    private PollInfo createPoll(String token, String question) {
        CreatePollRequest request = new CreatePollRequest();
        request.setQuestion(question);
        request.setOptions(List.of("Option A", "Option B", "Option C"));
        request.setEndTime(Instant.now().plus(1, ChronoUnit.HOURS));

        ResponseEntity<PollResponse> response = rest.exchange(
                baseUrl + "/api/polls",
                HttpMethod.POST,
                jsonEntity(request, token),
                PollResponse.class);
        assertThat(response.getStatusCode().value()).isEqualTo(201);
        PollResponse poll = response.getBody();
        assertThat(poll).isNotNull();

        List<String> options = poll.getOptions().stream()
                .map(PollResponse.OptionDto::getOptionId)
                .toList();
        return new PollInfo(poll.getPollId(), options);
    }

    private void castVote(String token, UUID pollId, String optionId) {
        VoteRequest request = new VoteRequest();
        request.setOptionId(optionId);

        ResponseEntity<Void> response = rest.exchange(
                baseUrl + "/api/polls/" + pollId + "/vote",
                HttpMethod.POST,
                jsonEntity(request, token),
                Void.class);
        assertThat(response.getStatusCode().value()).isEqualTo(200);
    }

    private HttpEntity<Object> jsonEntity(Object body, String token) {
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        if (token != null) {
            headers.setBearerAuth(token);
        }
        return new HttpEntity<>(body, headers);
    }

    private KafkaConsumer<String, VoteCastEvent> newObserver() {
        Properties properties = new Properties();
        properties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        properties.put(ConsumerConfig.GROUP_ID_CONFIG, "e2e-observer-" + UUID.randomUUID());
        properties.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        properties.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, JsonDeserializer.class);
        properties.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "latest");
        properties.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        properties.put(JsonDeserializer.TRUSTED_PACKAGES,
                "com.polling.event,com.voteprocessor.event");
        properties.put(JsonDeserializer.VALUE_DEFAULT_TYPE, VoteCastEvent.class.getName());
        properties.put(JsonDeserializer.USE_TYPE_INFO_HEADERS, false);

        KafkaConsumer<String, VoteCastEvent> consumer = new KafkaConsumer<>(properties);
        consumer.subscribe(List.of("vote_cast"));
        consumer.poll(Duration.ofMillis(500));
        return consumer;
    }

    private VoteCastEvent awaitPublishedEvent(
            KafkaConsumer<String, VoteCastEvent> consumer, UUID pollId) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
        while (System.nanoTime() < deadline) {
            for (ConsumerRecord<String, VoteCastEvent> record : consumer.poll(Duration.ofMillis(500))) {
                VoteCastEvent event = record.value();
                if (event != null && pollId.equals(event.getPollId())) {
                    return event;
                }
            }
        }
        throw new AssertionError("No Kafka event observed for poll " + pollId);
    }

    private long redisCount(UUID pollId, String optionId) {
        Object value = voteContext.getBean(
                        "redisTemplate",
                        org.springframework.data.redis.core.RedisTemplate.class)
                .opsForHash()
                .get("poll:" + pollId + ":results", optionId);
        return value == null ? 0L : Long.parseLong(value.toString());
    }

    private long voteCount(UUID pollId) {
        Integer count = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM votes WHERE poll_id = ?", Integer.class, pollId);
        return count == null ? 0L : count;
    }

    private Map<String, Long> databaseCounts(UUID pollId) {
        return jdbcTemplate.query(
                "SELECT option_id, COUNT(*) FROM votes WHERE poll_id = ? GROUP BY option_id",
                rs -> {
                    Map<String, Long> counts = new HashMap<>();
                    while (rs.next()) {
                        counts.put(rs.getString(1), rs.getLong(2));
                    }
                    return counts;
                },
                pollId);
    }

    private record PollInfo(UUID pollId, List<String> options) {
    }
}
