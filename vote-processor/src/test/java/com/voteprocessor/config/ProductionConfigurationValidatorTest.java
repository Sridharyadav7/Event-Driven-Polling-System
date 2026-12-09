package com.voteprocessor.config;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ProductionConfigurationValidatorTest {

    private static final String VALID_DB_PASSWORD = "prod-db-password-9f3a7c";

    @Test
    void validProductionConfigurationStarts() {
        assertThatCode(() -> new ProductionConfigurationValidator(
                "jdbc:postgresql://db:5432/polldb?sslmode=require",
                "polluser",
                VALID_DB_PASSWORD,
                "kafka:9092",
                "redis",
                "prod-redis-password"))
                .doesNotThrowAnyException();
    }

    @Test
    void missingDatabasePasswordFails() {
        assertThatThrownBy(() -> new ProductionConfigurationValidator(
                "jdbc:postgresql://db:5432/polldb",
                "polluser",
                "",
                "kafka:9092",
                "redis",
                "prod-redis-password"))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("SPRING_DATASOURCE_PASSWORD");
    }

    @Test
    void developmentDatabasePasswordFails() {
        assertThatThrownBy(() -> new ProductionConfigurationValidator(
                "jdbc:postgresql://db:5432/polldb",
                "polluser",
                "pollpassword",
                "kafka:9092",
                "redis",
                "prod-redis-password"))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("development default");
    }

    @Test
    void missingRedisPasswordFails() {
        assertThatThrownBy(() -> new ProductionConfigurationValidator(
                "jdbc:postgresql://db:5432/polldb",
                "polluser",
                VALID_DB_PASSWORD,
                "kafka:9092",
                "redis",
                ""))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("REDIS_PASSWORD");
    }
}
