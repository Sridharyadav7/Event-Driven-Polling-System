package com.voteprocessor.config;

import com.voteprocessor.VoteProcessorApplication;
import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.common.config.SaslConfigs;
import org.junit.jupiter.api.Test;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.core.ProducerFactory;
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

@Testcontainers
class ProductionProfileStartupTest {

    private static final String REDIS_PASSWORD = "test-redis-password-9f3a7c";

    @Container
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:15-alpine")
            .withDatabaseName("proddb")
            .withUsername("polluser")
            .withPassword("test-db-password-9f3a7c")
            .withInitScript("db/test-schema.sql");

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
    void productionProfileStartsWithValidEnvironment() {
        Map<String, Object> properties = new HashMap<>();
        properties.put("spring.datasource.url", postgres.getJdbcUrl());
        properties.put("spring.datasource.username", postgres.getUsername());
        properties.put("spring.datasource.password", postgres.getPassword());
        properties.put("spring.kafka.bootstrap-servers", kafka.getBootstrapServers());
        properties.put("spring.data.redis.host", redis.getHost());
        properties.put("spring.data.redis.port", redis.getMappedPort(6379));
        properties.put("spring.data.redis.password", REDIS_PASSWORD);
        properties.put("spring.flyway.locations", "classpath:db/vote-e2e-migration");
        properties.put("spring.flyway.table", "flyway_schema_history_vp_prod_test");
        properties.put("spring.main.banner-mode", "off");
        properties.put("logging.level.root", "WARN");
        addProductionSecurity(properties);

        try (ConfigurableApplicationContext context = new SpringApplicationBuilder(
                VoteProcessorApplication.class)
                .web(WebApplicationType.NONE)
                .profiles("prod")
                .run(toArgs(properties))) {

            assertThat(context.isActive()).isTrue();
            assertThat(context.getEnvironment().getActiveProfiles())
                    .containsExactly("prod");

            @SuppressWarnings("rawtypes")
            ConsumerFactory consumerFactory =
                    context.getBean("consumerFactory", ConsumerFactory.class);
            assertSecurity(consumerFactory.getConfigurationProperties());

            @SuppressWarnings("rawtypes")
            ProducerFactory producerFactory =
                    context.getBean("producerFactory", ProducerFactory.class);
            assertSecurity(producerFactory.getConfigurationProperties());

            LettuceConnectionFactory redisFactory =
                    context.getBean(LettuceConnectionFactory.class);
            assertThat(redisFactory.isUseSsl()).isTrue();
            assertThat(redisFactory.getPassword()).isEqualTo(REDIS_PASSWORD);

            assertThat(context.getBeansOfType(KafkaAdmin.class)).hasSize(1);
            assertSecurity(context.getBean(KafkaAdmin.class).getConfigurationProperties());
        }
    }

    @Test
    void productionProfileFailsWhenRedisPasswordIsMissing() {
        Map<String, Object> properties = new HashMap<>();
        properties.put("spring.datasource.url", postgres.getJdbcUrl());
        properties.put("spring.datasource.username", postgres.getUsername());
        properties.put("spring.datasource.password", postgres.getPassword());
        properties.put("spring.kafka.bootstrap-servers", kafka.getBootstrapServers());
        properties.put("spring.kafka.admin.fail-fast", "false");
        properties.put("spring.kafka.admin.operation-timeout", "2s");
        properties.put("spring.data.redis.host", redis.getHost());
        properties.put("spring.data.redis.port", redis.getMappedPort(6379));
        properties.put("spring.flyway.locations", "classpath:db/vote-e2e-migration");
        properties.put("spring.flyway.table", "flyway_schema_history_vp_prod_missing_test");
        properties.put("spring.main.banner-mode", "off");
        properties.put("logging.level.root", "WARN");
        addProductionSecurity(properties);

        assertThatThrownBy(() -> new SpringApplicationBuilder(VoteProcessorApplication.class)
                .web(WebApplicationType.NONE)
                .profiles("prod")
                .run(toArgs(properties)))
                .hasStackTraceContaining("REDIS_PASSWORD");
    }

    @Test
    void productionProfileFailsWhenRedisTlsIsDisabled() {
        Map<String, Object> properties = new HashMap<>();
        properties.put("spring.datasource.url", postgres.getJdbcUrl());
        properties.put("spring.datasource.username", postgres.getUsername());
        properties.put("spring.datasource.password", postgres.getPassword());
        properties.put("spring.kafka.bootstrap-servers", kafka.getBootstrapServers());
        properties.put("spring.kafka.admin.fail-fast", "false");
        properties.put("spring.kafka.admin.operation-timeout", "2s");
        properties.put("spring.data.redis.host", redis.getHost());
        properties.put("spring.data.redis.port", redis.getMappedPort(6379));
        properties.put("spring.data.redis.password", REDIS_PASSWORD);
        properties.put("spring.flyway.locations", "classpath:db/vote-e2e-migration");
        properties.put("spring.flyway.table", "flyway_schema_history_vp_prod_tls_test");
        properties.put("spring.main.banner-mode", "off");
        properties.put("logging.level.root", "WARN");
        properties.put("app.kafka.security.protocol", "SASL_SSL");
        properties.put("app.kafka.security.sasl-mechanism", "SCRAM-SHA-512");
        properties.put("app.kafka.security.sasl-username", "test-kafka-user");
        properties.put("app.kafka.security.sasl-password", "test-kafka-password");
        properties.put("app.redis.security.tls-enabled", "false");

        assertThatThrownBy(() -> new SpringApplicationBuilder(VoteProcessorApplication.class)
                .web(WebApplicationType.NONE)
                .profiles("prod")
                .run(toArgs(properties)))
                .hasStackTraceContaining("REDIS_TLS_ENABLED");
    }

    private static void addProductionSecurity(Map<String, Object> properties) {
        properties.put("app.kafka.security.protocol", "SASL_SSL");
        properties.put("app.kafka.security.sasl-mechanism", "SCRAM-SHA-512");
        properties.put("app.kafka.security.sasl-username", "test-kafka-user");
        properties.put("app.kafka.security.sasl-password", "test-kafka-password");
        properties.put("app.redis.security.tls-enabled", "true");
    }

    private static void assertSecurity(Map<String, Object> config) {
        assertThat(config)
                .containsEntry(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, "SASL_SSL")
                .containsEntry(SaslConfigs.SASL_MECHANISM, "SCRAM-SHA-512");
        assertThat(config.get(SaslConfigs.SASL_JAAS_CONFIG).toString())
                .contains("ScramLoginModule")
                .contains("test-kafka-user");
    }

    private static String[] toArgs(Map<String, Object> properties) {
        return properties.entrySet().stream()
                .map(entry -> "--" + entry.getKey() + "=" + entry.getValue())
                .toArray(String[]::new);
    }
}
