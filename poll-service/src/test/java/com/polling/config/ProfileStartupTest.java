package com.polling.config;

import com.polling.PollServiceApplication;
import com.polling.repository.UserRepository;
import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.common.config.SaslConfigs;
import org.junit.jupiter.api.Test;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.http.HttpHeaders;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.context.WebApplicationContext;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.springframework.security.test.web.servlet.setup.SecurityMockMvcConfigurers.springSecurity;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.options;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@Testcontainers
class ProfileStartupTest {

    private static final String REDIS_PASSWORD = "test-redis-password-9f3a7c";

    @Container
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:15-alpine")
            .withDatabaseName("proddb")
            .withUsername("polluser")
            .withPassword("test-db-password-9f3a7c");

    @Container
    static KafkaContainer kafka = new KafkaContainer(
            DockerImageName.parse("confluentinc/cp-kafka:7.6.0"))
            .withStartupTimeout(Duration.ofMinutes(3));

    @Container
    @SuppressWarnings("resource")
    static GenericContainer<?> redis = new GenericContainer<>("redis:7-alpine")
            .withExposedPorts(6379)
            .withCommand("redis-server", "--requirepass", REDIS_PASSWORD)
            .withStartupTimeout(Duration.ofMinutes(2));

    @Test
    void productionProfileStartsWithValidEnvironment() throws Exception {
        Map<String, Object> properties = commonProperties();
        properties.put("spring.data.redis.password", REDIS_PASSWORD);
        properties.put("app.jwt.secret",
                "p7Q2mN9xK4vB8cW1zR6tY3uH5jL0aF2dG4sE6iO8");
        properties.put("app.cors.allowed-origins", "https://allowed.example");
        addProductionSecurity(properties);

        try (ConfigurableApplicationContext context = new SpringApplicationBuilder(
                PollServiceApplication.class)
                .web(WebApplicationType.SERVLET)
                .profiles("prod")
                .run(toArgs(properties))) {

            assertThat(context.isActive()).isTrue();
            assertThat(context.getEnvironment().getActiveProfiles())
                    .containsExactly("prod");

            @SuppressWarnings("rawtypes")
            ProducerFactory producerFactory =
                    context.getBean("producerFactory", ProducerFactory.class);
            Map<String, Object> producerConfig = producerFactory.getConfigurationProperties();
            assertThat(producerConfig)
                    .containsEntry(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, "SASL_SSL")
                    .containsEntry(SaslConfigs.SASL_MECHANISM, "SCRAM-SHA-512");
            assertThat(producerConfig.get(SaslConfigs.SASL_JAAS_CONFIG).toString())
                    .contains("ScramLoginModule")
                    .contains("test-kafka-user");

            LettuceConnectionFactory redisFactory =
                    context.getBean(LettuceConnectionFactory.class);
            assertThat(redisFactory.isUseSsl()).isTrue();
            assertThat(redisFactory.getPassword()).isEqualTo(REDIS_PASSWORD);

            assertThat(context.getBeansOfType(KafkaAdmin.class)).hasSize(1);
            KafkaAdmin kafkaAdmin = context.getBean(KafkaAdmin.class);
            assertSecurity(kafkaAdmin.getConfigurationProperties());

            MockMvc mockMvc = MockMvcBuilders
                    .webAppContextSetup((WebApplicationContext) context)
                    .apply(springSecurity())
                    .build();

            assertAllowedCorsOrigin(mockMvc, "https://allowed.example");
            assertRejectedCorsOrigin(mockMvc, "https://rejected.example");

            mockMvc.perform(get("/v3/api-docs"))
                    .andExpect(status().isNotFound());
            mockMvc.perform(get("/swagger-ui/index.html"))
                    .andExpect(status().isNotFound());

            mockMvc.perform(get("/actuator/health/liveness"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.details").doesNotExist());
            mockMvc.perform(get("/actuator/health/readiness"))
                    .andExpect(status().isOk());
            mockMvc.perform(get("/actuator/prometheus"))
                    .andExpect(status().isOk());
            mockMvc.perform(get("/actuator/env"))
                    .andExpect(status().is4xxClientError());
        }
    }

    @Test
    void devProfileStillStartsWithLocalDefaults() throws Exception {
        Map<String, Object> properties = commonProperties();
        properties.put("spring.data.redis.password", REDIS_PASSWORD);
        properties.put("app.seed.enabled", "true");

        try (ConfigurableApplicationContext context = new SpringApplicationBuilder(
                PollServiceApplication.class)
                .web(WebApplicationType.SERVLET)
                .profiles("dev")
                .run(toArgs(properties))) {

            assertThat(context.isActive()).isTrue();
            assertThat(context.getBean(UserRepository.class).count()).isGreaterThanOrEqualTo(2);

            assertThat(context.getBeansOfType(KafkaAdmin.class)).hasSize(1);
            Map<String, Object> adminConfig =
                    context.getBean(KafkaAdmin.class).getConfigurationProperties();
            assertThat(adminConfig.get(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG))
                    .isNotEqualTo("SASL_SSL");
            assertThat(adminConfig).doesNotContainKey(SaslConfigs.SASL_MECHANISM);

            MockMvc mockMvc = MockMvcBuilders
                    .webAppContextSetup((WebApplicationContext) context)
                    .apply(springSecurity())
                    .build();
            assertAllowedCorsOrigin(mockMvc, "http://localhost:3000");
            mockMvc.perform(get("/v3/api-docs"))
                    .andExpect(status().isOk());
            mockMvc.perform(get("/swagger-ui/index.html"))
                    .andExpect(status().isOk());
        }
    }

    @Test
    void productionProfileFailsWhenDatabasePasswordIsMissing() {
        Map<String, Object> properties = commonProperties();
        properties.remove("spring.datasource.password");
        properties.put("spring.data.redis.password", REDIS_PASSWORD);
        properties.put("app.jwt.secret",
                "p7Q2mN9xK4vB8cW1zR6tY3uH5jL0aF2dG4sE6iO8");
        addProductionSecurity(properties);

        assertThatThrownBy(() -> new SpringApplicationBuilder(PollServiceApplication.class)
                .web(WebApplicationType.NONE)
                .profiles("prod")
                .run(toArgs(properties)))
                .hasStackTraceContaining("password authentication failed");
    }

    @Test
    void productionProfileFailsWhenKafkaSecurityProtocolIsMissing() {
        Map<String, Object> properties = commonProperties();
        properties.put("spring.data.redis.password", REDIS_PASSWORD);
        properties.put("app.jwt.secret",
                "p7Q2mN9xK4vB8cW1zR6tY3uH5jL0aF2dG4sE6iO8");
        properties.put("app.redis.security.tls-enabled", "true");
        properties.put("app.cors.allowed-origins", "https://allowed.example");

        assertThatThrownBy(() -> new SpringApplicationBuilder(PollServiceApplication.class)
                .web(WebApplicationType.NONE)
                .profiles("prod")
                .run(toArgs(properties)))
                .hasStackTraceContaining("KAFKA_SECURITY_PROTOCOL");
    }

    @Test
    void productionProfileFailsWhenJwtSecretIsAKnownPlaceholder() {
        Map<String, Object> properties = commonProperties();
        properties.put("spring.data.redis.password", REDIS_PASSWORD);
        properties.put("app.jwt.secret",
                "ChangeThisToASecureKeyInProductionAtLeast32Chars!");
        addProductionSecurity(properties);

        assertThatThrownBy(() -> new SpringApplicationBuilder(PollServiceApplication.class)
                .web(WebApplicationType.NONE)
                .profiles("prod")
                .run(toArgs(properties)))
                .hasStackTraceContaining("JWT_SECRET must not be a known placeholder");
    }

    private static void addProductionSecurity(Map<String, Object> properties) {
        properties.put("app.kafka.security.protocol", "SASL_SSL");
        properties.put("app.kafka.security.sasl-mechanism", "SCRAM-SHA-512");
        properties.put("app.kafka.security.sasl-username", "test-kafka-user");
        properties.put("app.kafka.security.sasl-password", "test-kafka-password");
        properties.put("app.redis.security.tls-enabled", "true");
        properties.put("app.cors.allowed-origins", "https://allowed.example");
    }

    private static void assertSecurity(Map<String, Object> config) {
        assertThat(config)
                .containsEntry(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, "SASL_SSL")
                .containsEntry(SaslConfigs.SASL_MECHANISM, "SCRAM-SHA-512");
        assertThat(config.get(SaslConfigs.SASL_JAAS_CONFIG).toString())
                .contains("ScramLoginModule")
                .contains("test-kafka-user");
    }

    private static void assertAllowedCorsOrigin(MockMvc mockMvc, String origin) throws Exception {
        mockMvc.perform(options("/api/polls")
                        .header(HttpHeaders.ORIGIN, origin)
                        .header(HttpHeaders.ACCESS_CONTROL_REQUEST_METHOD, "GET")
                        .header(HttpHeaders.ACCESS_CONTROL_REQUEST_HEADERS, "Authorization"))
                .andExpect(status().isOk())
                .andExpect(header().string(HttpHeaders.ACCESS_CONTROL_ALLOW_ORIGIN, origin))
                .andExpect(header().exists(HttpHeaders.ACCESS_CONTROL_ALLOW_HEADERS));

        mockMvc.perform(get("/api/polls?page=0&size=1")
                        .header(HttpHeaders.ORIGIN, origin))
                .andExpect(status().isOk())
                .andExpect(header().string(HttpHeaders.ACCESS_CONTROL_ALLOW_ORIGIN, origin));
    }

    private static void assertRejectedCorsOrigin(MockMvc mockMvc, String origin) throws Exception {
        mockMvc.perform(options("/api/polls")
                        .header(HttpHeaders.ORIGIN, origin)
                        .header(HttpHeaders.ACCESS_CONTROL_REQUEST_METHOD, "GET"))
                .andExpect(status().isForbidden());
    }

    private static String[] toArgs(Map<String, Object> properties) {
        return properties.entrySet().stream()
                .map(entry -> "--" + entry.getKey() + "=" + entry.getValue())
                .toArray(String[]::new);
    }

    private Map<String, Object> commonProperties() {
        Map<String, Object> properties = new HashMap<>();
        properties.put("spring.datasource.url", postgres.getJdbcUrl());
        properties.put("spring.datasource.username", postgres.getUsername());
        properties.put("spring.datasource.password", postgres.getPassword());
        properties.put("spring.kafka.bootstrap-servers", kafka.getBootstrapServers());
        properties.put("spring.kafka.admin.fail-fast", "false");
        properties.put("spring.kafka.admin.operation-timeout", "2s");
        properties.put("server.port", "0");
        properties.put("spring.data.redis.host", redis.getHost());
        properties.put("spring.data.redis.port", redis.getMappedPort(6379));
        properties.put("spring.main.banner-mode", "off");
        properties.put("logging.level.root", "WARN");
        return properties;
    }
}
